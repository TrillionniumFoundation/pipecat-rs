"""Full-original AWS endpoint decisions, provider planning and host formatting."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import subprocess
import sys
import tomllib
import unittest
from native import Buffer,load_module
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
MAX=1<<20
INVALID,SMALL,ROUTE,TARGET,LARGE=0x80000001,0x80000002,0x80000003,0x80000004,0x80000005
def args(buffers):
 out=[]
 for x in buffers:out.extend((x.ptr,x.size))
 return out
def generic_buffers(c):
 old=c["original"]
 return [Buffer(c["value"].encode()),Buffer(bytes.fromhex(old["expected_hex"])),
  Buffer(bytes.fromhex(old["required_path_hex"])),Buffer(bytes.fromhex(old["scheme_hex"])),
  Buffer(bytes.fromhex(old["host_hex"])),Buffer(bytes.fromhex(old["path_hex"]))]
def provider_buffers(c):
 old=c["original"]
 return [Buffer(c["value"].encode()),Buffer(c["region"].encode()),Buffer(bytes.fromhex(old["scheme_hex"])),
  Buffer(bytes.fromhex(old["host_hex"])),Buffer(bytes.fromhex(old["path_hex"]))]
class EndpointNativeTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module("protocol/aws_endpoint")
  cls.fixture=json.loads((HERE/"data/aws_endpoint_original.json").read_text())
 def unchanged(self,bs,before):
  for x,old in zip(bs,before):self.assertEqual(x.bytes(),old);x.assert_canaries()
 def test_01_original_source_constructor_spans_and_transcripts(self):
  r=self.fixture["receipt"]
  for key,path in [("original_auth_sha256",ROOT/"rust/crates/pipecat-aws-common/src/auth.rs"),
                   ("original_lock_sha256",ROOT/"rust/Cargo.lock"),("bridge_sha256",HERE/"aws_endpoint_oracle.rs")]:
   self.assertEqual(r[key],hashlib.sha256(path.read_bytes()).hexdigest())
  lock={(p["name"],p["version"]):p for p in tomllib.loads((ROOT/"rust/Cargo.lock").read_text())["package"]}
  for p in r["dependencies"]:
   for k in ("source","checksum"):self.assertEqual(p.get(k),lock[(p["name"],p["version"])].get(k))
  for s in r["regional_statements"]:
   raw=(ROOT/s["path"]).read_bytes();self.assertEqual(hashlib.sha256(raw).hexdigest(),s["source_sha256"])
   self.assertEqual(hashlib.sha256(raw[s["start"]:s["end"]]).hexdigest(),s["sha256"])
  self.assertEqual({s["provider"] for s in r["regional_statements"]},{1,2,3})
  from build_aws_endpoint_oracle import input_line,regional_source
  original,segments=regional_source()
  self.assertEqual(hashlib.sha256(original.encode()).hexdigest(),r["regional_source_sha256"])
  self.assertEqual(segments,r["regional_statements"])
  transcript="\n".join(input_line(c) for c in self.fixture["cases"])+"\n"
  self.assertEqual(hashlib.sha256(transcript.encode()).hexdigest(),r["input_sha256"])
  lines=[]
  for c in self.fixture["cases"]:
   o=c["original"]
   if c["kind"]=="I":lines.append("I\t"+str(int(o["loopback"])))
   elif c["kind"]=="R":lines.append("\t".join(["R",str(o["code"]),o["endpoint_hex"],o["required_path_hex"],str(int(o["websocket"]))]))
   else:lines.append("\t".join(["A",str(o["code"]),str(int(o["parsed"])),o["scheme_hex"],o["host_hex"],o["path_hex"],
     str(o["flags"]),str(o["port"]),str(o["port_present"]),o["formatted_host_hex"],o["serialized_hex"],
     o["expected_hex"],o["required_path_hex"],str(int(o["websocket"]))]))
  self.assertEqual(hashlib.sha256(("\n".join(lines)+"\n").encode()).hexdigest(),r["output_sha256"])
  self.assertEqual(len(self.fixture["cases"]),2123);self.assertTrue(r["test_only"])
 def test_02_original_ipaddr_loopback(self):
  count=0
  for c in self.fixture["cases"]:
   if c["kind"]!="I":continue
   with self.subTest(value=c["value"]):
    x=Buffer(c["value"].encode());before=x.bytes()
    self.assertEqual(self.lib.pc_aws_loopback_literal(x.ptr,x.size),int(c["original"]["loopback"]))
    self.unchanged([x],[before]);count+=1
  self.assertEqual(count,1544)
 def test_03_full_original_endpoint_decisions(self):
  count=0
  for c in self.fixture["cases"]:
   if c["kind"] not in ("E","P"):continue
   o=c["original"]
   # Parse failures are evidence about the still-external URL parser; no fake
   # native parser qualification is inferred from missing parsed components.
   if not o["parsed"] or (c["kind"]=="P" and o["code"]==INVALID):continue
   with self.subTest(kind=c["kind"],value=c["value"]):
    bs=generic_buffers(c);before=[x.bytes() for x in bs]
    self.assertEqual(self.lib.pc_aws_endpoint_admit(*args(bs),o["flags"],int(o["websocket"])),o["code"])
    self.unchanged(bs,before);count+=1
  self.assertEqual(count,516)
 def test_04_all_three_provider_planning_and_admission(self):
  plans=admissions=0
  for c in self.fixture["cases"]:
   o=c["original"]
   if c["kind"]=="R":
    r=Buffer(c["region"].encode());out=Buffer(256,fill=0xA5);report=Buffer(23,fill=0xC3)
    before=[x.bytes() for x in (r,out,report)]
    n=self.lib.pc_aws_regional_endpoint_size(r.ptr,r.size,c["provider"])
    code=self.lib.pc_aws_regional_endpoint(r.ptr,r.size,c["provider"],out.ptr,out.size,report.ptr,report.size)
    if o["code"]:
     self.assertEqual(n,INVALID);self.assertEqual(code,INVALID);self.unchanged([r,out,report],before)
    else:
     expected=bytes.fromhex(o["endpoint_hex"]);path=bytes.fromhex(o["required_path_hex"])
     self.assertEqual(n,len(expected));self.assertEqual(code,n)
     self.assertEqual(out.bytes(),expected+b"\xa5"*(256-n))
     self.assertEqual(struct.unpack("<4I",report.bytes()[:16]),(n,n-len(path),len(path),int(o["websocket"])))
     self.assertEqual(report.bytes()[16:],b"\xc3"*7)
     self.assertEqual(r.bytes(),before[0])
     for b in (r,out,report):b.assert_canaries()
    plans+=1
   elif c["kind"]=="P" and o["parsed"]:
    bs=provider_buffers(c);before=[x.bytes() for x in bs]
    self.assertEqual(self.lib.pc_aws_provider_endpoint_admit(*args(bs),o["flags"],c["provider"]),o["code"])
    self.unchanged(bs,before);admissions+=1
  self.assertEqual((plans,admissions),(39,450))
 def test_05_original_host_formatter_after_same_url_parse(self):
  count=0
  for c in self.fixture["cases"]:
   if c["kind"] not in ("E","P") or not c["original"]["parsed"]:continue
   o=c["original"];host=Buffer(bytes.fromhex(o["host_hex"]));hp=int(bool(o["flags"]&16))
   expected=bytes.fromhex(o["formatted_host_hex"]);out=Buffer(len(expected)+7,fill=0xA5)
   self.assertEqual(self.lib.pc_aws_host_size(host.ptr,host.size,hp,o["port"],o["port_present"]),len(expected))
   self.assertEqual(self.lib.pc_aws_host(host.ptr,host.size,hp,o["port"],o["port_present"],out.ptr,out.size),len(expected))
   self.assertEqual(out.bytes(),expected+b"\xa5"*7);host.assert_canaries();out.assert_canaries();count+=1
  self.assertEqual(count,528)
 def test_06_route_checks_precede_exact_expected_exception(self):
  chosen=[c for c in self.fixture["cases"] if c["kind"]=="E" and c["value"]==c["expected"] and c["original"]["parsed"]]
  accepted=denied=0
  for c in chosen:
   o=c["original"];bs=generic_buffers(c)
   self.assertEqual(self.lib.pc_aws_endpoint_admit(*args(bs),o["flags"],int(o["websocket"])),o["code"])
   if o["code"]==ROUTE:denied+=1
   elif o["code"]==0:accepted+=1
  self.assertGreater(denied,0);self.assertGreater(accepted,0)
 def test_07_url_parser_rejections_are_kept_outside_native_claim(self):
  failed=[c for c in self.fixture["cases"] if c["kind"] in ("E","P") and not c["original"]["parsed"]]
  self.assertEqual(len(failed),12)
  for c in failed:self.assertEqual(c["original"]["code"],INVALID)
  normalized=[c for c in self.fixture["cases"] if c["kind"]=="P" and "2130706433" in c["value"]]
  self.assertTrue(normalized)
  for c in normalized:self.assertEqual(bytes.fromhex(c["original"]["host_hex"]),b"127.0.0.1")

 def test_08_formatter_capacity_and_invalid_planning_are_atomic(self):
  for provider in (1,2,3):
   region=Buffer(b"cn-north-1");n=self.lib.pc_aws_regional_endpoint_size(region.ptr,region.size,provider)
   for outn,repn in [(0,16),(n-1,16),(n,0),(n,15)]:
    out,report=Buffer(outn,fill=0xA5),Buffer(repn,fill=0xC3);bs=[region,out,report];before=[x.bytes() for x in bs]
    self.assertEqual(self.lib.pc_aws_regional_endpoint(region.ptr,region.size,provider,out.ptr,out.size,report.ptr,report.size),SMALL)
    self.unchanged(bs,before)
  for provider in (0,4,0xffffffff):
   region,out,report=Buffer(b"us-east-1"),Buffer(256,fill=0xA5),Buffer(16,fill=0xC3);bs=[region,out,report];before=[x.bytes() for x in bs]
   self.assertEqual(self.lib.pc_aws_regional_endpoint_size(region.ptr,region.size,provider),INVALID)
   self.assertEqual(self.lib.pc_aws_regional_endpoint(region.ptr,region.size,provider,out.ptr,out.size,report.ptr,report.size),INVALID)
   self.unchanged(bs,before)
  host=Buffer(b"[::1]");n=len(b"[::1]:65535")
  for outn in (0,n-1):
   out=Buffer(outn,fill=0xA5);before=out.bytes()
   self.assertEqual(self.lib.pc_aws_host(host.ptr,host.size,1,65535,1,out.ptr,out.size),SMALL)
   self.unchanged([out],[before])
 def test_09_decimal_ports_and_presence(self):
  rng=random.Random(0x504F5254)
  ports=[0,1,9,10,80,99,100,443,999,1000,8443,9999,10000,65534,65535]+[rng.randrange(65536) for _ in range(1024)]
  for port in ports:
   host=Buffer(b"[::1]");expected=("[::1]:"+str(port)).encode();out=Buffer(len(expected)+3,fill=0xA5)
   self.assertEqual(self.lib.pc_aws_host(host.ptr,host.size,1,port,1,out.ptr,out.size),len(expected))
   self.assertEqual(out.bytes(),expected+b"\xa5"*3);host.assert_canaries();out.assert_canaries()
  for raw,hp,port,pp in [(b"x",0,0,0),(b"",2,0,0),(b"x",1,0,2),(b"x",1,1,0),(b"x",1,65536,1),(b"\xff",1,0,0)]:
   host,out=Buffer(raw),Buffer(32,fill=0xA5);before=out.bytes()
   self.assertEqual(self.lib.pc_aws_host_size(host.ptr,host.size,hp,port,pp),INVALID)
   self.assertEqual(self.lib.pc_aws_host(host.ptr,host.size,hp,port,pp,out.ptr,out.size),INVALID)
   self.unchanged([out],[before])
  out=Buffer(0)
  self.assertEqual(self.lib.pc_aws_host(None,0,0,0,0,out.ptr,out.size),0)
 def test_10_full_extent_and_host_length_overflow_limit(self):
  host=Buffer(b"h"*MAX);out=Buffer(MAX,fill=0xA5)
  self.assertEqual(self.lib.pc_aws_host(host.ptr,host.size,1,0,0,out.ptr,out.size),MAX)
  self.assertEqual(out.bytes(),host.bytes())
  before=out.bytes()
  self.assertEqual(self.lib.pc_aws_host_size(host.ptr,host.size,1,0,1),LARGE)
  self.assertEqual(self.lib.pc_aws_host(host.ptr,host.size,1,0,1,out.ptr,out.size),LARGE)
  self.unchanged([out],[before]);host.assert_canaries()
  literal=Buffer(b"["*(MAX-9)+b"127.0.0.1")
  self.assertEqual(literal.size,MAX);self.assertEqual(self.lib.pc_aws_loopback_literal(literal.ptr,literal.size),1);literal.assert_canaries()
 def test_11_invalid_parsed_representation_and_readonly_alias(self):
  c=next(c for c in self.fixture["cases"] if c["kind"]=="E" and c["original"]["parsed"] and c["original"]["code"]==0 and c["value"]==c["expected"])
  o=c["original"];bs=generic_buffers(c);base=args(bs)+[o["flags"],int(o["websocket"])]
  for flags,ws in [(32,0),(0,0),(16,2),(0xffffffff,1)]:
   a=base.copy();a[-2:]=[flags,ws]
   self.assertEqual(self.lib.pc_aws_endpoint_admit(*a),INVALID)
  for pos in range(6):
   bad=Buffer(b"\xff");a=base.copy();a[2*pos:2*pos+2]=[bad.ptr,bad.size]
   self.assertEqual(self.lib.pc_aws_endpoint_admit(*a),INVALID)
  a=base.copy();a[2:4]=a[:2]
  self.assertEqual(self.lib.pc_aws_endpoint_admit(*a),0)
  binary=Buffer(b"\xff");self.assertEqual(self.lib.pc_aws_loopback_literal(binary.ptr,binary.size),0)
 def test_12_foreign_buffer_guards(self):
  x=Buffer(b"127.0.0.1")
  self.assertEqual(self.lib.pc_aws_loopback_literal(x.ptr,MAX+1),1<<32)
  self.assertEqual(self.lib.pc_aws_loopback_literal(None,1),2<<32)
  self.assertEqual(self.lib.pc_aws_loopback_literal((1<<64)-2,4),3<<32)
  self.assertEqual(self.lib.pc_aws_loopback_literal(None,0),0)
  region,out,report=Buffer(b"us-east-1"),Buffer(256,fill=0xA5),Buffer(16,fill=0xC3)
  before=[v.bytes() for v in (region,out,report)]
  a=[region.ptr,region.size,1,out.ptr,out.size,report.ptr,report.size]
  for offset in (0,3,5):
   v=a.copy();v[offset+1]=MAX+1;self.assertEqual(self.lib.pc_aws_regional_endpoint(*v),1<<32)
   v=a.copy();v[offset]=None;v[offset+1]=1;self.assertEqual(self.lib.pc_aws_regional_endpoint(*v),2<<32)
   v=a.copy();v[offset]=(1<<64)-2;v[offset+1]=4;self.assertEqual(self.lib.pc_aws_regional_endpoint(*v),3<<32)
  self.assertEqual(self.lib.pc_aws_regional_endpoint(region.ptr,region.size,1,region.ptr,1,report.ptr,report.size),4<<32)
  self.assertEqual(self.lib.pc_aws_regional_endpoint(region.ptr,region.size,1,out.ptr,out.size,out.ptr,16),4<<32)
  self.unchanged([region,out,report],before)
  self.assertEqual(self.lib.pc_aws_host(x.ptr,x.size,1,80,1,x.ptr,x.size),4<<32)
 def test_13_native_planning_to_both_admission_entrypoints(self):
  count=0
  for c in self.fixture["cases"]:
   if c["kind"]!="P" or c.get("label")!="exact":continue
   o=c["original"];region=Buffer(c["region"].encode());out=Buffer(256,fill=0xA5);report=Buffer(16,fill=0xC3)
   n=self.lib.pc_aws_regional_endpoint(region.ptr,region.size,c["provider"],out.ptr,out.size,report.ptr,report.size)
   self.assertEqual(out.bytes()[:n],c["value"].encode())
   total,start,length,ws=struct.unpack("<4I",report.bytes());self.assertEqual(total,n)
   scheme,host,path=[Buffer(bytes.fromhex(o[k])) for k in ("scheme_hex","host_hex","path_hex")]
   self.assertEqual(self.lib.pc_aws_provider_endpoint_admit(out.ptr,n,region.ptr,region.size,scheme.ptr,scheme.size,
    host.ptr,host.size,path.ptr,path.size,o["flags"],c["provider"]),0)
   # Raw value, expected URL and required path are read-only spans of the
   # very same HIA-produced planning arena.
   self.assertEqual(self.lib.pc_aws_endpoint_admit(out.ptr,n,out.ptr,n,C.c_void_p(out.ptr.value+start),length,
    scheme.ptr,scheme.size,host.ptr,host.size,path.ptr,path.size,o["flags"],ws),0)
   for x in (region,out,report,scheme,host,path):x.assert_canaries()
   count+=1
  self.assertEqual(count,6)
 def test_14_native_receipt_no_allocation_and_deterministic_source(self):
  r=self.lib.hia_receipt["artifacts"]["shared"]
  self.assertTrue(r["claims"]["direct_machine_code"])
  for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(r["claims"][key])
  self.assertTrue(set(r["binary_inventory"]["unresolved_imports"])<=set(("abort","memcpy","memmove","memset")))
  subprocess.run([sys.executable,"-B",str(HERE.parent/"protocol/generate_aws_endpoint.py"),"--check"],check=True,capture_output=True,text=True)
if __name__=="__main__":unittest.main()
