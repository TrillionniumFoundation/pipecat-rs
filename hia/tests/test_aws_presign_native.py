"""Full-original Rust presign differential and native bounded ABI tests."""
from __future__ import annotations
import ctypes as C
import hashlib
import hmac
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
from test_aws_sigv4_native import ALLOCATOR_C as POST_ALLOCATOR_C

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
MAX=1<<20
SCRATCH=4324
REPORT=80
INVALID,SMALL,LARGE,ALLOCATION=0x80000001,0x80000002,0x80000003,0x80000004
BASE=dict(access="AKIDEXAMPLE",secret="wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
 token="TOKEN/+=",region="us-east-1",time="20241010T010203Z",
 host="transcribestreaming.us-east-1.amazonaws.com:8443",
 path="/stream-transcription-websocket",
 baseurl="wss://transcribestreaming.us-east-1.amazonaws.com:8443/stream-transcription-websocket",
 params=[["language-code","en-US"],["media-encoding","pcm"],["sample-rate","16000"]])
FIELDS=("access","secret","token","region","time","host","path","baseurl")
SPANS=("query","canonical","scope","text","signature","url","names","emptyhash")
KEYS=["X-Amz-Algorithm","X-Amz-Credential","X-Amz-Date","X-Amz-Expires","X-Amz-SignedHeaders","X-Amz-Security-Token"]
def b(value):return value.encode() if isinstance(value,str) else value
def fields(case):
 c=dict(BASE);c.update(case)
 if c.get("original",{}).get("ok"):
  for name,key in [("baseurl","baseurl_hex"),("host","host_hex"),("path","path_hex")]:
   c[name]=bytes.fromhex(c["original"][key])
 return [b(c.get(key) or b"") for key in FIELDS]
def pack_fields(case):
 c=dict(BASE);c.update(case);d=bytearray(struct.pack("<II",int(c["token"] is not None),0));s=bytearray()
 for value in fields(c):d.extend(struct.pack("<II",len(s),len(value)));s.extend(value)
 return bytes(d),bytes(s)
def pack_query(params):
 d=bytearray();s=bytearray()
 for key,value in params:
  key,value=b(key),b(value);no=len(s);s.extend(key);vo=len(s);s.extend(value)
  d.extend(struct.pack("<QQQQ",no,len(key),vo,len(value)))
 return bytes(d),bytes(s)
def args(buffers):
 result=[]
 for x in buffers:result.extend((x.ptr,x.size))
 return result
def reference(case):
 c=dict(BASE);c.update(case)
 access,secret,token,region,time,host,path,baseurl=fields(c)
 scope=time[:8]+b"/"+region+b"/transcribe/aws4_request"
 params={b(k):b(v) for k,v in c["params"]}
 params.update({b"X-Amz-Algorithm":b"AWS4-HMAC-SHA256",b"X-Amz-Credential":access+b"/"+scope,
  b"X-Amz-Date":time,b"X-Amz-Expires":b"300",b"X-Amz-SignedHeaders":b"host"})
 if c["token"] is not None:params[b"X-Amz-Security-Token"]=token
 def enc(x,double=False):
  value=quote_from_bytes(x,safe="-._~")
  return (value.replace("%3D","%253D") if double else value).encode()
 query=b"&".join(enc(k)+b"="+enc(params[k],True) for k in sorted(params))
 emptyhash=hashlib.sha256(b"").hexdigest().encode()
 canonical=b"GET\n"+path+b"\n"+query+b"\nhost:"+host+b"\n\nhost\n"+emptyhash
 text=b"AWS4-HMAC-SHA256\n"+time+b"\n"+scope+b"\n"+hashlib.sha256(canonical).hexdigest().encode()
 key=b"AWS4"+secret
 for item in (time[:8],region,b"transcribe",b"aws4_request",text):key=hmac.new(key,item,hashlib.sha256).digest()
 signature=key.hex().encode()
 url=baseurl+b"?"+query+b"&X-Amz-Signature="+signature
 result=dict(query=query,emptyhash=emptyhash,canonical=canonical,scope=scope,text=text,signature=signature,
             url=url,names=b"host",params=params)
 result["arena"]=b"".join(result[k] for k in ("query","emptyhash","canonical","scope","text","signature","url"))
 return result
def buffers(case,output=None,scratch=SCRATCH,report=REPORT):
 c=dict(BASE);c.update(case);fd,fs=pack_fields(c);qd,qs=pack_query(c["params"])
 n=len(reference(c)["arena"]) if output is None else output
 return [Buffer(fd),Buffer(fs),Buffer(qd),Buffer(qs),Buffer(n,fill=0xA5),Buffer(scratch,fill=0x5A),Buffer(report,fill=0xC3)]

class PresignNativeTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module("protocol/aws_presign")
  cls.original=json.loads((HERE/"data/aws_presign_original.json").read_text())
 def unchanged(self,bs,before):
  for x,old in zip(bs,before):self.assertEqual(x.bytes(),old);x.assert_canaries()
 def success(self,case):
  expected=reference(case);bs=buffers(case,output=len(expected["arena"])+7,scratch=SCRATCH+9,report=REPORT+11)
  before=[x.bytes() for x in bs]
  self.assertEqual(self.lib.pc_aws_presign_size(*args(bs[:4])),len(expected["arena"]))
  self.assertEqual(self.lib.pc_aws_presign(*args(bs)),0)
  self.unchanged(bs[:4],before[:4]);out,scratch,report=bs[4:]
  self.assertEqual(out.bytes(),expected["arena"]+b"\xa5"*7)
  self.assertEqual(scratch.bytes(),bytes(SCRATCH)+b"\x5a"*9)
  self.assertEqual(report.bytes()[80:],b"\xc3"*11)
  words=struct.unpack("<20I",report.bytes()[:80]);self.assertEqual(words[:4],(len(expected["arena"]),len(expected["params"]),1,0))
  for i,name in enumerate(SPANS):
   off,n=words[4+2*i:6+2*i];self.assertLessEqual(off+n,words[0]);self.assertEqual(n,len(expected[name]))
   self.assertEqual(out.bytes()[off:off+n],expected[name])
  for x in bs:x.assert_canaries()
  return expected
 def test_01_original_source_dependency_and_transcript_binding(self):
  r=self.original["receipt"]
  for key,path in [("original_auth_sha256",ROOT/"rust/crates/pipecat-aws-common/src/auth.rs"),
                   ("original_lock_sha256",ROOT/"rust/Cargo.lock"),("bridge_sha256",HERE/"aws_presign_oracle.rs")]:
   self.assertEqual(r[key],hashlib.sha256(path.read_bytes()).hexdigest())
  lock={(p["name"],p["version"]):p for p in tomllib.loads((ROOT/"rust/Cargo.lock").read_text())["package"]}
  for p in r["dependencies"]:
   pin=lock[(p["name"],p["version"])]
   for key in ("source","checksum"):self.assertEqual(p.get(key),pin.get(key))
  from build_aws_presign_oracle import input_line
  text="\n".join(input_line(c) for c in self.original["cases"])+"\n"
  self.assertEqual(r["input_sha256"],hashlib.sha256(text.encode()).hexdigest())
  lines=[]
  for c in self.original["cases"]:
   old=c["original"]
   lines.append("\t".join(["OK"]+[old[k] for k in ("baseurl_hex","host_hex","path_hex","signed_url_hex","debug_hex")])
                if old["ok"] else "ERR\t"+old["stage"])
  self.assertEqual(r["output_sha256"],hashlib.sha256(("\n".join(lines)+"\n").encode()).hexdigest())
  self.assertTrue(r["test_only"]);self.assertEqual(r["cases"],346)
 def test_02_full_original_rust_signed_urls_and_rejections(self):
  for c in self.original["cases"]:
   with self.subTest(case=c["label"]):
    if c["original"]["ok"]:
     expected=self.success(c)
     self.assertEqual(expected["url"],bytes.fromhex(c["original"]["signed_url_hex"]))
     self.assertEqual(bytes.fromhex(c["original"]["debug_hex"]),b"PresignedUrl([redacted])")
    else:
     bs=buffers(c,output=4096);before=[x.bytes() for x in bs]
     self.assertEqual(self.lib.pc_aws_presign_size(*args(bs[:4])),INVALID)
     self.assertEqual(self.lib.pc_aws_presign(*args(bs)),INVALID);self.unchanged(bs,before)
 def test_03_overrides_absent_token_and_existing_signature(self):
  cases={x["label"]:x for x in self.original["cases"]}
  x=self.success(cases["absent-token-keeps-caller-token"])
  self.assertIn(b"X-Amz-Security-Token=caller%2F%2B%253D",x["query"])
  x=self.success(cases["signature-parameter-kept"])
  self.assertEqual(x["url"].count(b"X-Amz-Signature="),2)
  x=self.success(cases["all-fixed-overwritten"]);self.assertNotIn(b"caller",x["query"])
  for label in ("empty-and-special-keys","case-sensitive-keys","url-components-8","url-components-9","url-components-10"):
   self.success(cases[label])
 def test_04_all_padding_residues_for_region_query_and_secret(self):
  for n in range(128):
   c=dict(BASE,region="r"*n,secret=("A+/="*40)[:n+1],params=[["x","v"*n]],token=None if n%2 else "TOKEN/+=")
   with self.subTest(length=n):self.success(c)
 def test_05_maximum_credentials_and_overridden_one_mib_query_input(self):
  self.success(dict(BASE,access="A"*256,secret="S"*4096,token="T"*16384))
  c=dict(BASE,params=[["X-Amz-Date","x"*(MAX-len("X-Amz-Date"))]])
  bs=buffers(c);self.assertEqual(bs[3].size,MAX)
  self.assertEqual(self.lib.pc_aws_presign(*args(bs)),0)
  self.assertEqual(bs[4].bytes(),reference(c)["arena"])
  for x in bs:x.assert_canaries()
 def test_06_capacity_rejection_preserves_every_caller_buffer(self):
  n=len(reference(BASE)["arena"])
  for out,sc,rep in [(0,SCRATCH,REPORT),(n-1,SCRATCH,REPORT),(n,0,REPORT),
                     (n,SCRATCH-1,REPORT),(n,SCRATCH,0),(n,SCRATCH,REPORT-1)]:
   bs=buffers(BASE,output=out,scratch=sc,report=rep);before=[x.bytes() for x in bs]
   self.assertEqual(self.lib.pc_aws_presign(*args(bs)),SMALL);self.unchanged(bs,before)
 def test_07_exact_output_extent_and_one_over(self):
  n=len(reference(BASE)["arena"]);c=dict(BASE,baseurl=BASE["baseurl"]+"#"+"u"*(MAX-n-1))
  bs=buffers(c);self.assertEqual(bs[4].size,MAX)
  self.assertEqual(self.lib.pc_aws_presign_size(*args(bs[:4])),MAX)
  self.assertEqual(self.lib.pc_aws_presign(*args(bs)),0);self.assertEqual(bs[4].bytes(),reference(c)["arena"])
  for x in bs:x.assert_canaries()
  c["baseurl"]+="u";bs=buffers(c,output=MAX);before=[x.bytes() for x in bs]
  self.assertEqual(self.lib.pc_aws_presign_size(*args(bs[:4])),LARGE)
  self.assertEqual(self.lib.pc_aws_presign(*args(bs)),LARGE);self.unchanged(bs,before)
 def test_08_query_map_count_and_merged_byte_limits(self):
  cases={x["label"]:x for x in self.original["cases"]}
  self.success(cases["final-128-with-token"]);self.success(cases["final-128-no-token"])
  for n in (123,128,129):
   c=dict(BASE,params=[[f"q{i}","v"] for i in range(n)])
   bs=buffers(c,output=32768);before=[x.bytes() for x in bs]
   self.assertEqual(self.lib.pc_aws_presign_size(*args(bs[:4])),LARGE)
   self.assertEqual(self.lib.pc_aws_presign(*args(bs)),LARGE);self.unchanged(bs,before)
  bs=buffers(BASE,output=1024)
  bs[2]=Buffer(struct.pack("<8Q",0,1,2,600000,1,1,2,600000));bs[3]=Buffer(b"ab"+b"v"*600000)
  before=[x.bytes() for x in bs]
  self.assertEqual(self.lib.pc_aws_presign(*args(bs)),LARGE);self.unchanged(bs,before)
 def test_09_descriptor_query_and_utf8_atomic_rejections(self):
  fd,fs=pack_fields(BASE)
  variants=[fd[:n] for n in (0,1,7,71)]+[fd+b"\0"]
  for pos,value in [(0,2),(4,1),(8,0xffffffff),(12,257),(16,len(fs)+1),(20,0xffffffff)]:
   d=bytearray(fd);struct.pack_into("<I",d,pos,value);variants.append(bytes(d))
  for d in variants:
   bs=buffers(BASE);bs[0]=Buffer(d);before=[x.bytes() for x in bs]
   self.assertEqual(self.lib.pc_aws_presign(*args(bs)),INVALID);self.unchanged(bs,before)
  for field,value in [("region",b"\xff"),("host",b"\xed\xa0\x80"),("path",b"\xc0\x80"),("baseurl",b"\x80")]:
   c=dict(BASE,**{field:value});bs=buffers(c);before=[x.bytes() for x in bs]
   self.assertEqual(self.lib.pc_aws_presign(*args(bs)),INVALID);self.unchanged(bs,before)
  for qd,qs in [(b"x",b""),(struct.pack("<4Q",0,1,0,1),b"\xff"),
                (struct.pack("<4Q",0xffffffffffffffff,1,0,0),b"a"),
                pack_query([["x","one"],["x","two"]])]:
   bs=buffers(BASE);bs[2]=Buffer(qd);bs[3]=Buffer(qs);before=[x.bytes() for x in bs]
   self.assertEqual(self.lib.pc_aws_presign(*args(bs)),INVALID);self.unchanged(bs,before)
 def test_10_foreign_extent_pointer_and_alias_guards(self):
  bs=buffers(BASE);a=args(bs);before=[x.bytes() for x in bs]
  for i in range(7):
   v=a.copy();v[2*i+1]=MAX+1;self.assertEqual(self.lib.pc_aws_presign(*v),1<<32)
   v=a.copy();v[2*i]=None;v[2*i+1]=1;self.assertEqual(self.lib.pc_aws_presign(*v),2<<32)
   v=a.copy();v[2*i]=(1<<64)-2;v[2*i+1]=4;self.assertEqual(self.lib.pc_aws_presign(*v),3<<32)
  for dst in (4,5,6):
   for src in range(7):
    if dst==src:continue
    v=a.copy();v[2*dst]=bs[src].ptr;v[2*dst+1]=1
    self.assertEqual(self.lib.pc_aws_presign(*v),4<<32)
  self.unchanged(bs,before)
 def test_11_readonly_alias_and_order_independent_maps(self):
  c=dict(BASE,params=list(reversed(BASE["params"])));self.success(c)
  d,s=pack_query(c["params"]);d=bytearray(d)
  for off in range(0,len(d),32):
   no,nl,vo,vl=struct.unpack_from("<4Q",d,off);struct.pack_into("<4Q",d,off,no+len(d),nl,vo+len(d),vl)
  both=Buffer(d+s);bs=buffers(c);a=args(bs);a[4:8]=[both.ptr,len(d),both.ptr,both.size]
  self.assertEqual(self.lib.pc_aws_presign_size(*a[:8]),bs[4].size)
  self.assertEqual(self.lib.pc_aws_presign(*a),0);self.assertEqual(bs[4].bytes(),reference(c)["arena"])
  both.assert_canaries()
 def test_12_reuse_scratch_and_output_tails(self):
  bs=buffers(BASE,output=len(reference(BASE)["arena"])+13,scratch=SCRATCH+7,report=REPORT+17)
  for _ in range(20):
   self.assertEqual(self.lib.pc_aws_presign(*args(bs)),0)
   self.assertEqual(bs[5].bytes(),bytes(SCRATCH)+b"\x5a"*7)
   self.assertEqual(bs[4].bytes()[-13:],b"\xa5"*13);self.assertEqual(bs[6].bytes()[-17:],b"\xc3"*17)
  for x in bs:x.assert_canaries()
 def test_13_allocation_failure_cleanup_and_sensitive_owner_wipe(self):
  cc=shutil.which("cc") or shutil.which("gcc");self.assertIsNotNone(cc)
  with tempfile.TemporaryDirectory(prefix="presign-allocation-test-") as td:
   p=Path(td);source=p/"allocator.c";library=p/"allocator.so";source.write_text(ALLOCATOR_C)
   subprocess.run([cc,"-shared","-fPIC","-O2","-Wall","-Wextra","-Werror",str(source),"-o",str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   r=subprocess.run([sys.executable,"-B",str(Path(__file__).resolve()),"--allocation-probe"],env=env,capture_output=True,text=True,timeout=60)
   self.assertEqual(r.returncode,0,r.stderr or r.stdout);e=json.loads(r.stdout)
   self.assertEqual(e,dict(status="PASS",fault_cases=20,dirty_frees=0))
 def test_14_native_receipt_and_deterministic_generation(self):
  self.assertEqual(self.lib.pc_aws_presign_scratch_bytes(),SCRATCH);self.assertEqual(self.lib.pc_aws_presign_report_bytes(),REPORT)
  claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"];self.assertTrue(claims["direct_machine_code"])
  for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(claims[key])
  subprocess.run([sys.executable,"-B",str(HERE.parent/"protocol/generate_aws_presign.py"),"--check"],check=True,capture_output=True,text=True)

# Reuse only the test-only allocator interposition prefix from the frozen POST
# tests; this wrapper changes the native argument count to 8/14 machine words.
ALLOCATOR_C=POST_ALLOCATOR_C[:POST_ALLOCATOR_C.index("typedef uint64_t (*F4)")]+r"""
typedef uint64_t (*F8)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*F14)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t presign_fault_call(void *fn,const uint64_t *a,uint64_t kind,uint64_t fail,uint64_t *stats) {
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t result;
 if(kind==0)result=((F8)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
  (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7]);
 else result=((F14)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
  (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9],
  (void*)(uintptr_t)a[10],a[11],(void*)(uintptr_t)a[12],a[13]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
 return result;
}
"""
def allocation_probe():
 lib=load_module("protocol/aws_presign");fn=C.CDLL(None).presign_fault_call
 fn.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fn.restype=C.c_uint64
 def invoke(c,kind,fail,output=None,expected_requests=None):
  bs=buffers(c,output=output);before=[x.bytes() for x in bs];words=[]
  for x in bs[:4] if kind==0 else bs:words.extend((x.ptr.value,x.size))
  a=(C.c_uint64*len(words))(*words);stats=(C.c_uint64*6)()
  native=lib.pc_aws_presign_size if kind==0 else lib.pc_aws_presign
  result=fn(C.cast(native,C.c_void_p),a,kind,fail,stats)
  want=expected_requests if expected_requests is not None else (8 if 1<=fail<=8 else 10)
  assert stats[0]==want,(result,list(stats),want)
  assert stats[1]==stats[2] and stats[3]==0 and stats[4]==0,(result,list(stats))
  for x in bs:x.assert_canaries()
  if fail:
   assert result==ALLOCATION,(fail,result,list(stats))
   assert [x.bytes() for x in bs]==before
  return result,bs,before
 faults=0
 for kind in (0,1):
  result,_,_=invoke(BASE,kind,0)
  assert result==(len(reference(BASE)["arena"]) if kind==0 else 0)
  for fail in range(1,11):invoke(BASE,kind,fail);faults+=1
 result,bs,before=invoke(dict(BASE,secret="bad key"),1,0,expected_requests=8)
 assert result==INVALID and [x.bytes() for x in bs]==before
 result,bs,before=invoke(BASE,1,0,output=1)
 assert result==SMALL and [x.bytes() for x in bs]==before
 print(json.dumps(dict(status="PASS",fault_cases=faults,dirty_frees=0)))
if __name__=="__main__":
 if sys.argv[1:]==["--allocation-probe"]:allocation_probe()
 else:unittest.main()
