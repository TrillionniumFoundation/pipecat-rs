"""Native qualification of Bedrock's already-collected Converse JSON body boundary."""
from __future__ import annotations
import ctypes as C
import gzip,hashlib,json,os,shutil,subprocess,sys,tempfile,tomllib,unittest
from pathlib import Path
from native import Buffer,load_module
from build_bedrock_converse_oracle import cases,input_line,probe_source,body
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
MAX=1<<20
INVALID_LIMIT,INVALID_JSON,MISSING_CONTENT,OUTPUT_LIMIT,SMALL,ALLOC=range(0x80000501,0x80000507)
def encode(value):return value if isinstance(value,bytes) else json.dumps(value,separators=(",",":"),ensure_ascii=False).encode()
class BedrockConverseTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module("services/bedrock_converse")
  cls.fixture=json.loads(gzip.decompress((HERE/"data/bedrock_converse_original.json.gz").read_bytes()))
 def unchanged(self,bs,before):
  self.assertEqual([b.bytes() for b in bs],before)
  for b in bs:b.assert_canaries()
 def invoke(self,raw,limit,expected,output=None):
  source=Buffer(raw);before=source.bytes()
  result=self.lib.pc_bedrock_converse_text_size(source.ptr,source.size,limit)
  target=expected["code"] if not expected["ok"] else len(bytes.fromhex(expected["text_hex"] or ""))
  self.assertEqual(result,target)
  size=output if output is not None else (16 if result>=0x80000000 else result+9)
  out=Buffer(size,fill=0xA5);obefore=out.bytes()
  actual=self.lib.pc_bedrock_converse_text(source.ptr,source.size,limit,out.ptr,out.size)
  if result<0x80000000 and size<result:
   self.assertEqual(actual,SMALL);self.assertEqual(out.bytes(),obefore)
  else:
   self.assertEqual(actual,target)
   if expected["ok"]:
    wanted=bytes.fromhex(expected["text_hex"] or "");self.assertEqual(out.bytes(),wanted+b"\xa5"*(size-len(wanted)))
   else:self.assertEqual(out.bytes(),obefore)
  self.assertEqual(source.bytes(),before);source.assert_canaries();out.assert_canaries()
  return actual
 def test_01_original_spans_crates_lock_and_transcripts(self):
  r=self.fixture["receipt"];self.assertTrue(r["test_only"])
  for entry in r["sources"]:self.assertEqual(hashlib.sha256((ROOT/entry["path"]).read_bytes()).hexdigest(),entry["sha256"])
  source,spans=probe_source();self.assertEqual(spans,r["probe_spans"])
  self.assertEqual(hashlib.sha256(source.encode()).hexdigest(),r["probe_sha256"])
  self.assertEqual(hashlib.sha256((HERE/"bedrock_converse_oracle.rs").read_bytes()).hexdigest(),r["bridge_sha256"])
  lock={(p["name"],p["version"]):p for p in tomllib.loads((ROOT/"rust/Cargo.lock").read_text())["package"]}
  for p in r["dependencies"]:
   self.assertIn((p["name"],p["version"]),lock)
   for k in ("source","checksum"):self.assertEqual(p.get(k),lock[(p["name"],p["version"])].get(k))
  self.assertTrue(r["rustc"].startswith("rustc 1.99.1 "))
  self.assertEqual(r["cases"],len(self.fixture["cases"]))
  transcript="\n".join(input_line(c) for c in self.fixture["cases"])+"\n"
  self.assertEqual(hashlib.sha256(transcript.encode()).hexdigest(),r["input_sha256"])
  output=self.fixture["original_output"]
  self.assertEqual(hashlib.sha256(output.encode()).hexdigest(),r["output_sha256"])
  self.assertEqual([json.loads(x) for x in output.splitlines()],[c["original"] for c in self.fixture["cases"]])
  self.assertEqual([input_line(c) for c in cases()],[input_line(c) for c in self.fixture["cases"]])
 def test_02_all_original_body_cases(self):
  for c in self.fixture["cases"]:
   with self.subTest(label=c["label"],limit=c["max_output"]):
    self.invoke(bytes.fromhex(c["body_hex"]),c["max_output"],c["original"])
 def test_03_exact_output_capacity_and_atomic_rejection(self):
  for text in ["a","é中😀","\0x","quoted\"\\\n"]:
   raw=encode(body([{"text":""},{"text":text},{"text":"later"}]));expected=dict(ok=True,text_hex=text.encode().hex());length=len(text.encode())
   for size in [0,length-1,length,length+7]:self.invoke(raw,length,expected,size)
  self.invoke(encode(body([None,{},{"text":""}])),1,dict(ok=True,text_hex=None),0)
 def test_04_error_precedence_full_value_admission_and_first_selection(self):
  checks=[
   (b"\xff",0,INVALID_LIMIT),
   (b"{}",0,INVALID_LIMIT),
   (b"\xff",1,INVALID_JSON),
   (encode(body({})),1,MISSING_CONTENT),
   (encode(body([{"text":"too long"},{"text":"a"}])),1,OUTPUT_LIMIT),
   (b'{"output":{"message":{"content":[{"text":"a"}]}},"discard":1e309}',1,INVALID_JSON),
   (b'{"output":{"message":{"content":[{"text":"a"}]}},"discard":"\\ud800"}',1,INVALID_JSON)]
  for raw,limit,code in checks:self.invoke(raw,limit,dict(ok=False,code=code),0)
  self.invoke(encode(body([{"text":"a"},{"text":"x"*1000}])),1,dict(ok=True,text_hex=b"a".hex()),1)
 def test_05_foreign_guards_and_unaligned_canaries(self):
  source,out=Buffer(encode(body([{"text":"x"}]))),Buffer(16,fill=0xA5);before=[source.bytes(),out.bytes()]
  for ptr,size,status in [(source.ptr,MAX+1,1),(C.c_void_p(0),1,2),(C.c_void_p((1<<64)-8),16,3)]:
   self.assertEqual(self.lib.pc_bedrock_converse_text_size(ptr,size,0),status<<32)
   self.assertEqual(self.lib.pc_bedrock_converse_text(ptr,size,0,out.ptr,out.size),status<<32);self.unchanged([source,out],before)
  for ptr,size,status in [(out.ptr,MAX+1,1),(C.c_void_p(0),1,2),(C.c_void_p((1<<64)-8),16,3),(C.c_void_p(source.ptr.value+1),1,4)]:
   self.assertEqual(self.lib.pc_bedrock_converse_text(source.ptr,source.size,0,ptr,size),status<<32);self.unchanged([source,out],before)
 def test_06_receipt_and_generated_source(self):
  artifact=self.lib.hia_receipt["artifacts"]["shared"];claims=artifact["claims"]
  self.assertTrue(claims["direct_machine_code"])
  for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(claims[key])
  self.assertTrue(set(artifact["binary_inventory"]["unresolved_imports"])<=set(("abort","calloc","malloc","free","memcpy","memmove","memset")))
  subprocess.run([sys.executable,"-B",str(HERE.parent/"services/generate_bedrock_converse.py"),"--check"],check=True,capture_output=True,text=True)
 def test_07_allocation_failure_atomicity_and_owner_erasure(self):
  cc=shutil.which("cc") or shutil.which("gcc");self.assertIsNotNone(cc)
  with tempfile.TemporaryDirectory(prefix="bedrock-converse-allocation-") as td:
   path=Path(td);source=path/"allocator.c";library=path/"allocator.so";source.write_text(ALLOCATOR_C)
   subprocess.run([cc,"-shared","-fPIC","-O2","-Wall","-Wextra","-Werror",str(source),"-o",str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   r=subprocess.run([sys.executable,"-B",str(Path(__file__).resolve()),"--allocation-probe"],env=env,capture_output=True,text=True,timeout=60)
   self.assertEqual(r.returncode,0,r.stderr or r.stdout);e=json.loads(r.stdout)
   self.assertEqual(e["status"],"PASS");self.assertEqual(e["dirty_frees"],0);self.assertEqual(e["live_owners"],0)
   self.assertEqual(e["paths"],12);self.assertGreaterEqual(e["fault_cases"],30)

from test_aws_sigv4_native import ALLOCATOR_C as SHARED_ALLOCATOR_C
ALLOCATOR_C=SHARED_ALLOCATOR_C.split("typedef uint64_t (*F4)")[0]+r"""
typedef uint64_t (*F3)(void*,uint64_t,uint64_t);
typedef uint64_t (*F5)(void*,uint64_t,uint64_t,void*,uint64_t);
uint64_t converse_fault_call(void *fn,const uint64_t *a,uint64_t mode,uint64_t fail,uint64_t *stats) {
    for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
    fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
    uint64_t result;
    if(mode==0)result=((F3)fn)((void*)(uintptr_t)a[0],a[1],a[2]);
    else result=((F5)fn)((void*)(uintptr_t)a[0],a[1],a[2],(void*)(uintptr_t)a[3],a[4]);
    armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
    return result;
}
"""
def allocation_probe():
 lib=load_module("services/bedrock_converse");shim=C.CDLL(None).converse_fault_call
 shim.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];shim.restype=C.c_uint64
 found=encode(body([{},{"text":""},{"text":"yes"}]))
 paths=[(found,MAX,16,3),(encode(body([{},{"text":""}])),1,0,0),(b"\xff",1,16,INVALID_JSON),
  (b"{}",1,16,MISSING_CONTENT),(encode(body([{"text":"long"}])),1,16,OUTPUT_LIMIT),(found,MAX,0,3)]
 faults=0
 for raw,limit,size,expected in paths:
  for mode in [0,1]:
   def invoke(fail):
    source,out=Buffer(raw),Buffer(size,fill=0xA5);bs=[source,out];before=[b.bytes() for b in bs]
    values=[source.ptr.value,source.size,limit]+([] if mode==0 else [out.ptr.value,out.size])
    vector=(C.c_uint64*len(values))(*values);stats=(C.c_uint64*6)()
    fn=lib.pc_bedrock_converse_text_size if mode==0 else lib.pc_bedrock_converse_text
    result=shim(C.cast(fn,C.c_void_p),vector,mode,fail,stats)
    assert stats[1]==stats[2] and stats[3]==stats[4]==0,(mode,fail,result,list(stats))
    for b in bs:b.assert_canaries()
    assert source.bytes()==before[0]
    target=ALLOC if fail else (SMALL if mode==1 and expected<0x80000000 and size<expected else expected)
    assert result==target,(mode,fail,result,target,list(stats))
    if fail or mode==0 or result>=0x80000000:assert [b.bytes() for b in bs]==before
    return list(stats)
   stats=invoke(0)
   for fail in range(1,stats[0]+1):invoke(fail);faults+=1
 print(json.dumps(dict(status="PASS",paths=12,fault_cases=faults,dirty_frees=0,live_owners=0)))
if __name__=="__main__":
 if sys.argv[1:]==["--allocation-probe"]:allocation_probe()
 else:unittest.main()
