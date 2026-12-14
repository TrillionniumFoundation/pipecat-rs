"""Native Bedrock route and prepared-body request composition qualification."""
from __future__ import annotations
import ctypes as C
import gzip
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import struct
import subprocess
import sys
import tempfile
import tomllib
import unittest
from urllib.parse import quote_from_bytes
from native import Buffer,load_module
from test_aws_sigv4_native import reference as post_reference, ALLOCATOR_C as POST_ALLOCATOR_C
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
MAX=1<<20
INVALID,SMALL,LARGE,ALLOC=0x80000001,0x80000002,0x80000003,0x80000004
CREDENTIAL,REGION,LIMITS,ENDPOINT,BODY_LIMIT,MODEL,SIGNING,URL_META=range(0x80000010,0x80000018)
REPORT=144
NAMES=("route","canonical_uri","url","host","accept","headers","post_arena",
       "canonical_request","scope","text","signature","authorization","signed_names","bodyhash")
def argv(buffers):
 result=[]
 for b in buffers:result.extend((b.ptr,b.size))
 return result
def case_parts(c):
 o=c["original"];p=o["parsed"]
 model=o["prepared"]["model"] if o["prepared"]["ok"] else c["request"]["model"]
 return [c["access"].encode(),c["secret"].encode(),(c["token"] or "").encode(),c["region"].encode(),c["time"].encode(),
  model.encode(),c["endpoint"].encode(),bytes.fromhex(p["scheme_hex"]),bytes.fromhex(p["host_hex"]),
  bytes.fromhex(p["path_hex"]),bytes.fromhex(p["origin_hex"])]
def packed(parts,*,token=False,stream=True,flags=16,port=0,port_present=0,limits=None,timeouts=7,retry=0):
 if limits is None:limits=[24<<20,4<<20,64<<20,8<<20,16]
 strings=b"".join(parts);pairs=[];position=0
 for part in parts:pairs.extend((position,len(part)));position+=len(part)
 return struct.pack("<8I5Q22I",int(token),int(stream),flags,port,int(port_present),timeouts,retry,0,*limits,*pairs),strings
def pack_case(c):
 p=c["original"]["parsed"]
 return packed(case_parts(c),token=c["token"] is not None,stream=c["streaming"],flags=p["flags"],
  port=p["port"],port_present=p["port_present"],limits=c["limits"],timeouts=c["timeout_flags"],retry=c["retry"])
def base():
 host=b"bedrock-runtime.us-east-1.amazonaws.com";origin=b"https://"+host+b"/"
 return [b"AKIDEXAMPLE",b"public-test-secret",b"T+//==",b"us-east-1",b"20241010T010203Z",
  b"arn:aws:bedrock:us-east-1:123456789012:inference-profile/model:v1",origin,b"https",host,b"/",origin]
def expected(parts,body,stream=True,token=True,port=0,port_present=False):
 suffix=b"converse-stream" if stream else b"converse"
 encoded=quote_from_bytes(parts[5],safe="-._~").encode()
 path=b"/model/"+encoded+b"/"+suffix
 canonical=b"/model/"+quote_from_bytes(encoded,safe="-._~").encode()+b"/"+suffix
 url=parts[10][:-1]+path
 host=parts[8]+(b":"+str(port).encode() if port_present else b"")
 accept=b"application/vnd.amazon.eventstream" if stream else b"application/json"
 post=post_reference(dict(access=parts[0],secret=parts[1],token=parts[2] if token else None,
  region=parts[3],service=b"bedrock",time=parts[4],host=host,uri=canonical),body=body)
 headers=b"accept:"+accept+b"\n"+post["headers"]
 values=dict(route=path,canonical_uri=canonical,url=url,host=host,accept=accept,headers=headers,
  post_arena=post["arena"],canonical_request=post["canonical"],scope=post["scope"],text=post["text"],
  signature=post["signature"],authorization=post["authorization"],signed_names=post["names"],bodyhash=post["bodyhash"])
 values["arena"]=path+canonical+url+host+accept+post["arena"]+headers
 values["header_values"]=dict(post["values"]);values["header_values"][b"accept"]=accept
 return values
def buffers(desc,strings,body,output=65536,report=REPORT):
 return [Buffer(desc),Buffer(strings),Buffer(body),Buffer(output,fill=0xA5),Buffer(report,fill=0xC3)]
class BedrockRequestTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module("services/bedrock_request")
  cls.fixture=json.loads(gzip.decompress((HERE/"data/bedrock_request_original.json.gz").read_bytes()))
 def unchanged(self,buffers,before):
  for b,data in zip(buffers,before):self.assertEqual(b.bytes(),data);b.assert_canaries()
 def success(self,parts,body,**options):
  options.setdefault("token",True);options.setdefault("stream",True)
  desc,strings=packed(parts,**options)
  ref=expected(parts,body,stream=options["stream"],token=options["token"],
   port=options.get("port",0),port_present=options.get("port_present",False))
  bs=buffers(desc,strings,body,len(ref["arena"])+7,REPORT+9);before=[b.bytes() for b in bs]
  self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),1),len(ref["arena"]))
  self.unchanged(bs,before)
  self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),0),len(ref["arena"]))
  self.unchanged(bs[:3],before[:3])
  self.assertEqual(bs[3].bytes(),ref["arena"]+b"\xa5"*7)
  self.assertEqual(bs[4].bytes()[REPORT:],b"\xc3"*9)
  words=struct.unpack("<36I",bs[4].bytes()[:REPORT])
  self.assertEqual(words[:8],(len(ref["arena"]),1,len(ref["header_values"]),3 if options["token"] else 1,len(body),int(options["stream"]),0,0))
  for i,name in enumerate(NAMES):
   offset,length=words[8+2*i:10+2*i]
   self.assertLessEqual(offset+length,words[0]);self.assertEqual(bs[3].bytes()[offset:offset+length],ref[name],name)
  for b in bs:b.assert_canaries()
  return ref
 def test_01_whole_original_crates_and_route_source_are_bound(self):
  r=self.fixture["receipt"]
  self.assertTrue(r["test_only"]);self.assertEqual(r["cases"],722)
  for source in r["sources"]:self.assertEqual(hashlib.sha256((ROOT/source["path"]).read_bytes()).hexdigest(),source["sha256"])
  self.assertEqual(r["bridge_sha256"],hashlib.sha256((HERE/"bedrock_request_oracle.rs").read_bytes()).hexdigest())
  from build_bedrock_request_oracle import route_source,input_line
  source,span=route_source();self.assertEqual(span,r["route_span"])
  self.assertEqual(hashlib.sha256(source.encode()).hexdigest(),r["route_source_sha256"])
  lock={(p["name"],p["version"]):p for p in tomllib.loads((ROOT/"rust/Cargo.lock").read_text())["package"]}
  for p in r["dependencies"]:
   original=lock[(p["name"],p["version"])]
   for k in ("source","checksum"):self.assertEqual(p.get(k),original.get(k))
  self.assertIn("rustc 1.99.",r["rustc"])
  self.assertNotIn("--ignore-rust-version",r["command"]);self.assertIn("--offline",r["command"])
  transcript="\n".join(input_line(c) for c in self.fixture["cases"])+"\n"
  self.assertEqual(hashlib.sha256(transcript.encode()).hexdigest(),r["input_sha256"])
  original="\n".join(json.dumps(c["original"],ensure_ascii=False,separators=(",",":")) for c in self.fixture["cases"])+"\n"
  self.assertEqual(hashlib.sha256(original.encode()).hexdigest(),r["output_sha256"])
 def test_02_original_model_validation_and_route_bytes(self):
  models=routes=0
  for c in self.fixture["cases"]:
   if c["kind"]!="route":continue
   original=c["original"];model=Buffer(c["model"].encode());before=model.bytes()
   code=self.lib.pc_bedrock_model_validate(model.ptr,model.size)
   self.assertEqual(code,0 if original["model_valid"] else MODEL,c)
   total=self.lib.pc_bedrock_route_size(model.ptr,model.size,int(c["streaming"]))
   if not original["model_valid"]:
    self.assertEqual(total,MODEL);out,rep=Buffer(512,fill=0xA5),Buffer(16,fill=0xC3)
    prior=[out.bytes(),rep.bytes()]
    self.assertEqual(self.lib.pc_bedrock_route(model.ptr,model.size,int(c["streaming"]),out.ptr,out.size,rep.ptr,rep.size),MODEL)
    self.unchanged([out,rep],prior)
   else:
    self.assertTrue(original["route_ok"])
    path=bytes.fromhex(original["path_hex"]);canonical=bytes.fromhex(original["canonical_hex"])
    self.assertEqual(total,len(path)+len(canonical))
    out,rep=Buffer(total+5,fill=0xA5),Buffer(21,fill=0xC3)
    self.assertEqual(self.lib.pc_bedrock_route(model.ptr,model.size,int(c["streaming"]),out.ptr,out.size,rep.ptr,rep.size),total)
    self.assertEqual(out.bytes(),path+canonical+b"\xa5"*5)
    self.assertEqual(rep.bytes(),struct.pack("<4I",0,len(path),len(path),len(canonical))+b"\xc3"*5)
    self.assertEqual(bytes.fromhex(original["url_hex"]),c["origin"].encode()[:-1]+path)
    routes+=1
   self.unchanged([model],[before]);models+=1
  self.assertEqual((models,routes),(318,170))
 def test_03_full_original_public_client_requests(self):
  compared=success=rejected=0
  for c in self.fixture["cases"]:
   if c["kind"]!="request":continue
   old=c["original"]
   if not old["parsed"]["parsed"] or not old["prepared"]["ok"]:continue
   body=bytes.fromhex(old["prepared"]["body_hex"])
   with self.subTest(label=c["label"]):
    if old["ok"]:
     parsed=old["parsed"]
     ref=self.success(case_parts(c),body,token=c["token"] is not None,stream=c["streaming"],
      flags=parsed["flags"],port=parsed["port"],port_present=parsed["port_present"],
      limits=c["limits"],timeouts=c["timeout_flags"],retry=c["retry"])
     self.assertEqual(old["method"],"POST");self.assertEqual(bytes.fromhex(old["body_hex"]),body)
     self.assertEqual(bytes.fromhex(old["url_hex"]),ref["url"])
     self.assertEqual(bytes.fromhex(old["route"]["path_hex"]),ref["route"])
     self.assertEqual(bytes.fromhex(old["route"]["canonical_hex"]),ref["canonical_uri"])
     header_values={h["name"].encode():bytes.fromhex(h["value_hex"]) for h in old["headers"]}
     self.assertEqual(ref["header_values"],header_values)
     for header in old["headers"]:self.assertEqual(header["sensitive"],header["name"] in ("authorization","x-amz-security-token"))
     success+=1
    else:
     d,s=pack_case(c);bs=buffers(d,s,body);before=[b.bytes() for b in bs]
     for mode in (0,1):
      self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),mode),old["code"])
      self.unchanged(bs,before)
     rejected+=1
   compared+=1
  self.assertEqual((compared,success,rejected),(387,195,192))
 def test_04_explicit_parser_and_body_adapter_boundaries(self):
  rows=[c for c in self.fixture["cases"] if c["kind"]=="request"]
  parse_fail=[c for c in rows if not c["original"]["parsed"]["parsed"]]
  prepare_fail=[c for c in rows if not c["original"]["prepared"]["ok"]]
  self.assertEqual((len(rows),len(parse_fail),len(prepare_fail)),(404,3,14))
  full=next(c for c in rows if c["label"]=="full-body")
  self.assertEqual(len(bytes.fromhex(full["original"]["body_hex"])),MAX)
  # These actual upstream failures remain separate from this prepared-body ABI.
  for c in parse_fail+prepare_fail:self.assertFalse(c["original"]["ok"])
 def test_05_accept_is_added_after_signing(self):
  parts=base();body=b'{"messages":[]}'
  for token in (False,True):
   for stream in (False,True):
    parts[2]=b"T+//==" if token else b""
    ref=self.success(parts,body,token=token,stream=stream)
    self.assertNotIn(b"accept",ref["signed_names"].split(b";"))
    self.assertTrue(ref["headers"].startswith(b"accept:"))
    self.assertIn(b"/bedrock/aws4_request",ref["scope"])
 def test_06_every_output_capacity_failure_is_atomic(self):
  parts=base();body=b"{}";d,s=packed(parts,token=True);ref=expected(parts,body)
  for outsize,repsize in [(0,REPORT),(len(ref["arena"])-1,REPORT),(len(ref["arena"]),0),(len(ref["arena"]),REPORT-1)]:
   bs=buffers(d,s,body,outsize,repsize);before=[b.bytes() for b in bs]
   self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),0),SMALL)
   self.unchanged(bs,before)
   self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),1),len(ref["arena"]))
   self.unchanged(bs,before)
  model=Buffer(parts[5]);total=self.lib.pc_bedrock_route_size(model.ptr,model.size,1)
  for a,b in [(total-1,16),(total,15),(0,0)]:
   out,rep=Buffer(a,fill=0xA5),Buffer(b,fill=0xC3);before=[out.bytes(),rep.bytes()]
   self.assertEqual(self.lib.pc_bedrock_route(model.ptr,model.size,1,out.ptr,out.size,rep.ptr,rep.size),SMALL)
   self.unchanged([out,rep],before)

 def test_07_descriptor_and_scalar_rejections_are_atomic(self):
  d,s=packed(base(),token=True)
  variants=[d[:-1],d+b"\0"]
  for offset,value in [(0,2),(4,2),(8,32),(12,65536),(16,2),(20,16),(24,2),(28,1),(12,80)]:
   b=bytearray(d);struct.pack_into("<I",b,offset,value);variants.append(bytes(b))
  for i in range(11):
   for offset,value in [(72+8*i,len(s)+1),(76+8*i,0xffffffff)]:
    b=bytearray(d);struct.pack_into("<I",b,offset,value);variants.append(bytes(b))
  for bad in variants:
   bs=buffers(bad,s,b"{}");before=[b.bytes() for b in bs]
   self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),0),INVALID)
   self.unchanged(bs,before)
  bs=buffers(d,s,b"{}");before=[b.bytes() for b in bs]
  self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),2),INVALID);self.unchanged(bs,before)
  for raw in (b"\xff",b"a/./b",b"a/../b",b"a"*2049):
   b=Buffer(raw);self.assertEqual(self.lib.pc_bedrock_model_validate(b.ptr,b.size),MODEL)
  model=Buffer(b"a");self.assertEqual(self.lib.pc_bedrock_route_size(model.ptr,model.size,2),INVALID)
 def test_08_stage_ordering_and_representation_failures(self):
  parts=base();body=b"{}"
  cases=[]
  def add(change,expected,**opts):
   p=parts.copy()
   for i,value in change.items():p[i]=value
   cases.append((p,opts,expected))
  add({0:b"",3:b"",5:b".."},CREDENTIAL)
  add({3:b"",5:b".."},REGION,limits=[0,4<<20,64<<20,8<<20,16])
  add({6:b"http://localhost/",8:b"localhost",5:b".."},LIMITS,limits=[0,4<<20,64<<20,8<<20,16])
  add({6:b"http://localhost/",7:b"http",8:b"localhost",4:b""},ENDPOINT)
  add({4:b""},BODY_LIMIT,limits=[1,4<<20,64<<20,8<<20,16])
  add({5:b"..",4:b""},MODEL)
  add({4:b""},SIGNING)
  add({10:b"missing-trailing-slash"},URL_META)
  add({10:b"\xff/"},URL_META)
  add({},ENDPOINT,flags=0)
  add({},LIMITS,timeouts=7,retry=1)
  for p,options,code in cases:
   d,s=packed(p,token=True,**options);bs=buffers(d,s,body);before=[b.bytes() for b in bs]
   for mode in (0,1):
    self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),mode),code)
    self.unchanged(bs,before)
 def test_09_readonly_alias_and_full_strings_extent(self):
  parts=base();body=b"{}";d,s=packed(parts,token=True)
  raw=Buffer(s+body);desc=Buffer(d);ref=expected(parts,body)
  out,report=Buffer(len(ref["arena"])),Buffer(REPORT)
  start=C.c_void_p(raw.ptr.value+len(s))
  self.assertEqual(self.lib.pc_bedrock_request(desc.ptr,desc.size,raw.ptr,raw.size,start,len(body),
   out.ptr,out.size,report.ptr,report.size,0),len(ref["arena"]))
  self.assertEqual(out.bytes(),ref["arena"])
  for b in (raw,desc,out,report):b.assert_canaries()
  bs=buffers(d,s+b"x"*(MAX-len(s)),body,len(ref["arena"]),REPORT)
  before=[b.bytes() for b in bs]
  self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),0),len(ref["arena"]))
  self.unchanged(bs[:3],before[:3]);self.assertEqual(bs[3].bytes(),ref["arena"])
  # Multiple read-only descriptors can point to the same admitted string.
  d=bytearray(d);d[80:88]=d[72:80];parts[1]=parts[0]
  ref=expected(parts,body);bs=buffers(bytes(d),s,body,len(ref["arena"]),REPORT)
  self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),0),len(ref["arena"]))
  self.assertEqual(bs[3].bytes(),ref["arena"])
 def test_10_full_extent_body_and_explicit_config_bound(self):
  parts=base();body=b'"'+b"a"*(MAX-2)+b'"'
  self.success(parts,body,limits=[64<<20,16,256<<20,1,1024])
  d,s=packed(parts,token=True,limits=[MAX-1,4<<20,64<<20,8<<20,16])
  bs=buffers(d,s,body);before=[b.bytes() for b in bs]
  self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),0),BODY_LIMIT);self.unchanged(bs,before)
  d,s=packed(parts,token=True,limits=[64<<20,4<<20,64<<20,8<<20,16])
  bs=buffers(d,s,body);before=[b.bytes() for b in bs];a=argv(bs);a[5]=MAX+1
  self.assertEqual(self.lib.pc_bedrock_request(*a,0),1<<32);self.unchanged(bs,before)
 def test_11_defensive_arena_bound_is_not_url_parser_qualification(self):
  # Deliberately inconsistent parsed-origin metadata exercises the ABI's
  # independent resource bound. It is never counted as a valid URL parse.
  parts=base();body=b"{}";initial=expected(parts,body)
  delta=MAX-len(initial["arena"])
  parts[10]=b"h"*(len(parts[10])+delta-1)+b"/"
  d,s=packed(parts,token=True);self.assertLessEqual(len(s),MAX)
  ref=expected(parts,body);self.assertEqual(len(ref["arena"]),MAX)
  bs=buffers(d,s,body,MAX,REPORT)
  self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),0),MAX)
  self.assertEqual(bs[3].bytes(),ref["arena"])
  for b in bs:b.assert_canaries()
  parts[10]=b"h"+parts[10];d,s=packed(parts,token=True);bs=buffers(d,s,body,MAX,REPORT);before=[b.bytes() for b in bs]
  for mode in (0,1):
   self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),mode),LARGE);self.unchanged(bs,before)
 def test_12_foreign_extent_null_wrap_and_alias_guards(self):
  d,s=packed(base(),token=True);bs=buffers(d,s,b"{}");before=[b.bytes() for b in bs];baseargs=argv(bs)
  for i in range(5):
   for ptr,length,status in [(baseargs[2*i],MAX+1,1),(None,1,2),((1<<64)-2,4,3)]:
    a=baseargs.copy();a[2*i:2*i+2]=[ptr,length]
    self.assertEqual(self.lib.pc_bedrock_request(*a,0),status<<32)
    self.unchanged(bs,before)
  for source in range(5):
   for mutable in (3,4):
    if source==mutable:continue
    a=baseargs.copy();a[2*mutable:2*mutable+2]=[bs[source].ptr,1]
    self.assertEqual(self.lib.pc_bedrock_request(*a,0),4<<32)
    self.unchanged(bs,before)
  model=Buffer(b"m");rep=Buffer(16)
  self.assertEqual(self.lib.pc_bedrock_route(model.ptr,model.size,1,model.ptr,1,rep.ptr,rep.size),4<<32)
  self.assertEqual(self.lib.pc_bedrock_model_validate(None,0),MODEL)
 def test_13_allocation_failures_release_and_clear_all_temporary_owners(self):
  cc=shutil.which("cc") or shutil.which("gcc")
  self.assertIsNotNone(cc,"the test-only allocator interposer requires a C compiler")
  with tempfile.TemporaryDirectory(prefix="bedrock-allocation-") as td:
   directory=Path(td);source=directory/"allocator.c";library=directory/"allocator.so";source.write_text(ALLOCATOR_C)
   subprocess.run([cc,"-shared","-fPIC","-O2","-Wall","-Wextra","-Werror",str(source),"-o",str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,"-B",str(Path(__file__).resolve()),"--allocation-probe"],env=env,capture_output=True,text=True,timeout=120)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout)
   receipt=json.loads(result.stdout);self.assertEqual(receipt["status"],"PASS")
   self.assertEqual(receipt["dirty_frees"],0);self.assertEqual(receipt["live_owners"],0)
   self.assertEqual(receipt["request_allocations"],39);self.assertEqual(receipt["route_allocations"],2)
   self.assertEqual(receipt["fault_cases"],80)
 def test_14_original_limit_boundaries_and_retry_modes_are_exercised(self):
  cases=[c for c in self.fixture["cases"] if c["kind"]=="request"]
  self.assertEqual(sum(c["label"].startswith("timeouts-") for c in cases),32)
  self.assertGreaterEqual(sum(c["label"].startswith("limits-") for c in cases),25)
  # One bad field can never be hidden by a measure-only call.
  for c in cases:
   if not c["label"].startswith(("timeouts-","limits-")):continue
   old=c["original"]
   if old["ok"]:continue
   d,s=pack_case(c);bs=buffers(d,s,bytes.fromhex(old["prepared"]["body_hex"]),0,0)
   self.assertEqual(self.lib.pc_bedrock_request(*argv(bs),1),old["code"])
 def test_15_native_receipt_composition_and_regeneration(self):
  r=self.lib.hia_receipt["artifacts"]["shared"];claims=r["claims"]
  self.assertTrue(claims["direct_machine_code"])
  for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(claims[key])
  self.assertTrue(set(r["binary_inventory"]["unresolved_imports"])<=set(("abort","calloc","malloc","free","memcpy","memmove","memset")))
  subprocess.run([sys.executable,"-B",str(HERE.parent/"services/generate_bedrock_request.py"),"--check"],check=True,capture_output=True,text=True)

# Test-only native allocator interception. The source is shared with the
# already-qualified signer harness; the new adapters only describe this ABI.
# It performs no request construction, parsing or signing in production.
ALLOCATOR_C=POST_ALLOCATOR_C.split("typedef uint64_t (*F4)")[0]+r"""
typedef uint64_t (*F7)(void*,uint64_t,uint32_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*F11)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,uint32_t);
uint64_t bedrock_fault_call(void *fn,const uint64_t *a,uint64_t kind,uint64_t fail,uint64_t *stats) {
    for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
    fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
    uint64_t result;
    if(kind==0)result=((F7)fn)((void*)(uintptr_t)a[0],a[1],(uint32_t)a[2],
        (void*)(uintptr_t)a[3],a[4],(void*)(uintptr_t)a[5],a[6]);
    else result=((F11)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
        (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],
        (void*)(uintptr_t)a[8],a[9],(uint32_t)a[10]);
    armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
    return result;
}
"""
def allocation_probe():
 lib=load_module("services/bedrock_request");shim=C.CDLL(None).bedrock_fault_call
 shim.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)]
 shim.restype=C.c_uint64
 def execute(fn,values,kind,fail,bs,expect_error=None):
  flat=[x.value if isinstance(x,C.c_void_p) else x for x in values]
  vector=(C.c_uint64*len(flat))(*flat);stats=(C.c_uint64*6)();before=[b.bytes() for b in bs]
  result=shim(C.cast(fn,C.c_void_p),vector,kind,fail,stats)
  assert stats[1]==stats[2] and stats[3]==0 and stats[4]==0,(result,fail,list(stats))
  for b in bs:b.assert_canaries()
  if fail or expect_error is not None:
   assert result==(ALLOC if fail else expect_error),(result,fail,expect_error,list(stats))
   assert [b.bytes() for b in bs]==before
  return result,list(stats),bs,before
 def request(mode,fail=0,parts=None,options=None,output=None,report=REPORT,expect_error=None):
  if parts is None:parts=base()
  if options is None:options={}
  d,s=packed(parts,token=True,**options);body=b"{}"
  ref=expected(parts,body);bs=buffers(d,s,body,len(ref["arena"]) if output is None else output,report)
  result,stats,bs,before=execute(lib.pc_bedrock_request,argv(bs)+[mode],1,fail,bs,expect_error)
  if not fail and expect_error is None:
   assert result==len(ref["arena"]),(result,stats)
   if mode:assert [b.bytes() for b in bs]==before
   else:assert bs[3].bytes()==ref["arena"]
  return stats
 faults=0;request_allocations=0
 for mode in (0,1):
  stats=request(mode);request_allocations=stats[0];assert request_allocations==39,stats
  for fail in range(1,request_allocations+1):request(mode,fail);faults+=1
 for index,value,code,options in [
  (0,b"",CREDENTIAL,{}),(3,b"",REGION,{}),(5,b"..",MODEL,{}),(4,b"",SIGNING,{}),
  (10,b"bad-origin",URL_META,{}),(10,b"\xff/",URL_META,{}),
  (6,b"https://wrong.example/",ENDPOINT,{}),
  (0,base()[0],LIMITS,{"limits":[0,4<<20,64<<20,8<<20,16]}),
  (0,base()[0],BODY_LIMIT,{"limits":[1,4<<20,64<<20,8<<20,16]})]:
  parts=base();parts[index]=value
  request(0,parts=parts,options=options,expect_error=code)
 request(0,output=1,expect_error=SMALL);request(0,report=REPORT-1,expect_error=SMALL)
 model=Buffer(base()[5]);size=lib.pc_bedrock_route_size(model.ptr,model.size,1)
 route_allocations=0
 for fail in range(3):
  out,report=Buffer(size,fill=0xA5),Buffer(16,fill=0xC3)
  values=[model.ptr,model.size,1,out.ptr,out.size,report.ptr,report.size]
  result,stats,_,_=execute(lib.pc_bedrock_route,values,0,fail,[model,out,report])
  if not fail:assert result==size;route_allocations=stats[0];assert route_allocations==2
  else:faults+=1
 print(json.dumps(dict(status="PASS",fault_cases=faults,request_allocations=request_allocations,
  route_allocations=route_allocations,dirty_frees=0,live_owners=0)))
if __name__=="__main__":
 if sys.argv[1:]==["--allocation-probe"]:allocation_probe()
 else:unittest.main()
