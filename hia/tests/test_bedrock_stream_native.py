"""Original-crate differential and native ABI/resource qualification for ConverseDecoder."""
from __future__ import annotations
import ctypes as C
import gzip,hashlib,json,os,random,shutil,struct,subprocess,sys,tempfile,tomllib,unittest
from pathlib import Path
from native import Buffer,load_module
from build_bedrock_stream_oracle import wire,e,start,delta,reasoning,tool,tool_input,close,stop,usage,finish,input_line,cases
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
MAX=1<<20
STATE=33024
META=33056
BAD_STATE,SMALL,ALLOC=0x80000101,0x80000102,0x80000103
PROTOCOL,OUTPUT_LIMIT,TOOL_FINISH=0x80000201,0x80000202,0x80000203
def argv(buffers):
 result=[]
 for b in buffers:result.extend((b.ptr,b.size))
 return result
def words(data,at=0,count=1):return struct.unpack_from("<"+"I"*count,data,at)
def span(meta,data,at):
 off,length=words(meta,at,2)
 if off+length>len(data):raise AssertionError("output span exceeds published bytes")
 return data[off:off+length]
def decode(meta,data,result):
 version,events,count,amount,reason,reasonlen,reserved0,reserved1=words(meta,0,8)
 assert version==1 and events==result and events<=2 and count<=1024
 assert reason<=5 and reasonlen<=128 and reserved0==reserved1==0
 assert meta[32+reasonlen:160]==bytes(128-reasonlen)
 assert amount<=len(data)
 payload=data[:amount];blocks=[];base=160+64*events
 for i in range(count):
  row=base+32*i;kind,flags=words(meta,row,2)
  a,b,c=(span(meta,payload,row+off) for off in (8,16,24))
  if kind==1:
   assert flags==0 and not b and not c;item=dict(kind="text",text_hex=a.hex())
  elif kind==2:
   assert flags==int(bool(b)) and not c;item=dict(kind="reasoning",text_hex=a.hex(),signature_hex=b.hex() if flags else None)
  elif kind==3:
   assert flags==0 and a and not b and not c;item=dict(kind="redacted",bytes_hex=a.hex())
  elif kind==4:
   assert flags in (0,2)
   arguments={} if flags&2 else json.loads(c)
   assert isinstance(arguments,dict)
   item=dict(kind="tool",id_hex=a.hex(),name_hex=b.hex(),arguments=arguments)
  else:raise AssertionError("unknown block kind")
  blocks.append(item)
 output=[]
 for i in range(events):
  row=160+64*i;kind,flags=words(meta,row,2);bs,bn=words(meta,row+16,2)
  assert bs+bn<=len(blocks)
  if kind==1:item=dict(kind="started")
  elif kind==2:item=dict(kind="content_started")
  elif kind in (3,4):item=dict(kind="text_delta" if kind==3 else "thought_delta",text_hex=span(meta,payload,row+8).hex())
  elif kind==5:item=dict(kind="checkpoint",blocks=blocks[bs:bs+bn])
  elif kind==6:
   prompt,completion,total,read,write=struct.unpack_from("<5Q",meta,row+24)
   assert flags<=3
   item=dict(kind="usage",prompt=prompt,completion=completion,total=total,cache_read=read if flags&1 else None,
    cache_write=write if flags&2 else None,reasoning=None)
  elif kind==7:item=dict(kind="completed",blocks=blocks[bs:bs+bn],reason=reason,other_hex=meta[32:32+reasonlen].hex() if reason==5 else None)
  else:raise AssertionError("unknown event kind")
  output.append(item)
 used=160+events*64+count*32
 return dict(ok=True,events=output),used,amount

class Stream:
 def __init__(self,lib,capacity=4096,max_event=MAX,max_output=MAX):
  self.lib=lib;self.state=Buffer(STATE+7,fill=0xD9);self.pool=Buffer(capacity,fill=0xE7)
  result=lib.pc_bedrock_stream_init(*argv([self.state,self.pool]),max_event,max_output)
  assert result==0
  assert self.state.bytes()[STATE:]==b"\xd9"*7 and self.pool.bytes()==bytes(capacity)
  self.calls=0
 def snapshot(self):return self.state.bytes(),self.pool.bytes()
 def restore(self,snapshot):
  for b,raw in zip([self.state,self.pool],snapshot):C.memmove(b.ptr,raw,len(raw))
 def call(self,action,metacap=META+9,datacap=None,check=True):
  if datacap is None:datacap=min(MAX,self.pool.size+9)
  output=Buffer(metacap,fill=0xA5);data=Buffer(datacap,fill=0xC7);before=self.snapshot()
  if action.get("finish"):
   bs=[self.state,self.pool,output,data];result=self.lib.pc_bedrock_stream_finish(*argv(bs))
  else:
   source=Buffer(bytes.fromhex(action["wire_hex"]));source_before=source.bytes()
   bs=[self.state,self.pool,source,output,data];result=self.lib.pc_bedrock_stream_event(*argv(bs))
   assert source.bytes()==source_before
  self.calls+=1
  for b in bs:b.assert_canaries()
  assert self.state.bytes()[STATE:]==before[0][STATE:]
  if result>=0x80000000:
   assert output.bytes()==b"\xa5"*metacap and data.bytes()==b"\xc7"*datacap
   if check:
    expected=bytearray(before[0])
    semantic=result>>32==0 and result not in (SMALL,ALLOC,BAD_STATE)
    if semantic and (not action.get("finish") or result==TOOL_FINISH):struct.pack_into("<I",expected,8,words(expected,8)[0]|8)
    assert self.state.bytes()==bytes(expected) and self.pool.bytes()==before[1]
   return dict(ok=False,code=result),bs
  observation,used,amount=decode(output.bytes(),data.bytes(),result)
  assert output.bytes()[used:]==b"\xa5"*(metacap-used)
  assert data.bytes()[amount:]==b"\xc7"*(datacap-amount)
  if action.get("finish"):
   oldused=words(before[0],32)[0]
   assert self.pool.bytes()[:oldused]==bytes(oldused)
   assert self.pool.bytes()[oldused:]==before[1][oldused:]
   assert words(self.state.bytes(),8,2)==(8,0) and words(self.state.bytes(),32,2)==(0,0)
   assert self.state.bytes()[128:STATE]==bytes(STATE-128)
  return observation,bs

class BedrockStreamTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module("services/bedrock_stream")
  cls.fixture=json.loads(gzip.decompress((HERE/"data/bedrock_stream_original.json.gz").read_bytes()))
 def test_01_original_source_lock_bridge_and_transcripts(self):
  r=self.fixture["receipt"];self.assertTrue(r["test_only"])
  self.assertEqual(r["cases"],len(self.fixture["cases"]))
  self.assertEqual(r["actions"],sum(len(c["actions"]) for c in self.fixture["cases"]))
  for source in r["sources"]:self.assertEqual(hashlib.sha256((ROOT/source["path"]).read_bytes()).hexdigest(),source["sha256"])
  self.assertEqual(r["bridge_sha256"],hashlib.sha256((HERE/"bedrock_stream_oracle.rs").read_bytes()).hexdigest())
  lock={(p["name"],p["version"]):p for p in tomllib.loads((ROOT/"rust/Cargo.lock").read_text())["package"]}
  for p in r["dependencies"]:
   self.assertIn((p["name"],p["version"]),lock)
   for k in ("source","checksum"):self.assertEqual(p.get(k),lock[(p["name"],p["version"])].get(k))
  self.assertTrue(r["rustc"].startswith("rustc 1.99.1 "))
  transcript="\n".join(input_line(c) for c in self.fixture["cases"])+"\n"
  self.assertEqual(hashlib.sha256(transcript.encode()).hexdigest(),r["input_sha256"])
  output=self.fixture["original_output"]
  self.assertEqual(hashlib.sha256(output.encode()).hexdigest(),r["output_sha256"])
  self.assertEqual([json.loads(line) for line in output.splitlines()],[c["original"] for c in self.fixture["cases"]])
  self.assertEqual([input_line(c) for c in cases()],[input_line(c) for c in self.fixture["cases"]])
 def test_02_complete_original_state_machine_differential(self):
  total=0
  for c in self.fixture["cases"]:
   capacity=MAX if c["label"] in ("full-retained","signature-full-and-over") else 8192
   stream=Stream(self.lib,capacity,c["max_event"],c["max_output"])
   for i,(action,original) in enumerate(zip(c["actions"],c["original"]["results"])):
    with self.subTest(trace=c["label"],action=i):
     observed,_=stream.call(action)
     expected={k:v for k,v in original.items() if k!="error"}
     self.assertEqual(observed,expected)
    total+=1
  self.assertEqual(total,self.fixture["receipt"]["actions"])

 def test_03_backpressure_atomicity_and_exact_output_capacity(self):
  s=Stream(self.lib,64)
  for cap in (0,159,223):
   old=s.snapshot();result,_=s.call(start(),metacap=cap,datacap=0);self.assertEqual(result["code"],SMALL);self.assertEqual(s.snapshot(),old)
  self.assertEqual(s.call(start(),metacap=224,datacap=0)[0]["events"],[{"kind":"started"}])
  action=delta(0,"中")
  for mc,dc in [(287,3),(288,2),(0,0)]:
   old=s.snapshot();result,_=s.call(action,metacap=mc,datacap=dc);self.assertEqual(result["code"],SMALL);self.assertEqual(s.snapshot(),old)
  self.assertEqual(s.call(action,metacap=288,datacap=3)[0]["events"],
   [{"kind":"content_started"},{"kind":"text_delta","text_hex":"中".encode().hex()}])
  self.assertTrue(s.call(close(0),metacap=160,datacap=0)[0]["ok"])
  self.assertTrue(s.call(stop(),metacap=160,datacap=0)[0]["ok"])
  old=s.snapshot()
  for mc,dc in [(255,3),(256,2)]:
   result,_=s.call(finish(),metacap=mc,datacap=dc);self.assertEqual(result["code"],SMALL);self.assertEqual(s.snapshot(),old)
  self.assertEqual(s.call(finish(),metacap=256,datacap=3)[0]["events"][0]["blocks"],[dict(kind="text",text_hex="中".encode().hex())])
  self.assertEqual(s.call(finish())[0]["code"],PROTOCOL)
 def test_04_checkpoint_backpressure_and_pool_growth_retry(self):
  s=Stream(self.lib,3,max_output=64);s.call(start());s.call(reasoning(0,"text","a"))
  s.call(reasoning(0,"signature","s"));old=s.snapshot()
  for mc,dc in [(255,2),(256,1)]:
   self.assertEqual(s.call(close(0),metacap=mc,datacap=dc)[0]["code"],SMALL);self.assertEqual(s.snapshot(),old)
  self.assertEqual(s.call(close(0),metacap=256,datacap=2)[0]["events"][0]["kind"],"checkpoint")
  old=s.snapshot()
  self.assertEqual(s.call(delta(1,"more"))[0]["code"],SMALL);self.assertEqual(s.snapshot(),old)
  larger=Buffer(32,fill=0xE7);C.memmove(larger.ptr,s.pool.bytes(),s.pool.size);s.pool=larger
  self.assertEqual(s.call(delta(1,"more"))[0]["events"],[dict(kind="text_delta",text_hex=b"more".hex())])
  self.assertTrue(s.call(close(1))[0]["ok"]);s.call(stop());self.assertTrue(s.call(finish())[0]["ok"])
 def test_05_zero_capacity_empty_buffers_and_reset(self):
  s=Stream(self.lib,0,max_output=0);s.call(start());s.call(delta(0,""));s.call(close(0));s.call(stop())
  self.assertEqual(s.call(finish(),datacap=0)[0]["events"][0]["blocks"],[dict(kind="text",text_hex="")])
  self.assertEqual(self.lib.pc_bedrock_stream_init(*argv([s.state,s.pool]),MAX,0),0)
  s.call(start());self.assertEqual(s.call(delta(0,"x"))[0]["code"],OUTPUT_LIMIT)
  short,pool=Buffer(STATE-1,fill=0xAA),Buffer(8,fill=0xBB);before=[b.bytes() for b in (short,pool)]
  self.assertEqual(self.lib.pc_bedrock_stream_init(*argv([short,pool]),MAX,MAX),SMALL)
  self.assertEqual([b.bytes() for b in (short,pool)],before)
 def test_06_semantic_poison_and_finish_retry_are_distinct(self):
  s=Stream(self.lib);old=s.snapshot()
  self.assertEqual(s.call(finish())[0]["code"],PROTOCOL);self.assertEqual(s.snapshot(),old)
  s.call(start());s.call(tool(0));old=s.snapshot()
  self.assertEqual(s.call(finish())[0]["code"],PROTOCOL);self.assertEqual(s.snapshot(),old)
  s.call(close(0));s.call(stop())
  self.assertEqual(s.call(finish())[0]["code"],TOOL_FINISH)
  self.assertEqual(s.call(e("metadata",{}))[0]["code"],PROTOCOL)
  s=Stream(self.lib);s.call(start());s.call(reasoning(0,"signature","s"))
  self.assertEqual(s.call(reasoning(0,"text","x"))[0]["code"],PROTOCOL)
  self.assertEqual(s.call(close(0))[0]["code"],PROTOCOL)
 def test_07_state_admission_rejects_corruption_atomically(self):
  s=Stream(self.lib);baseline=s.snapshot()
  mutations=[(0,0),(4,2),(8,16),(12,6),(32,8193),(36,129),(256,3),(260,5),(256,2),(264,8193),(268,1)]
  for offset,value in mutations:
   with self.subTest(offset=offset,value=value):
    s.restore(baseline);raw=bytearray(s.state.bytes());struct.pack_into("<I",raw,offset,value);C.memmove(s.state.ptr,bytes(raw),len(raw));before=s.snapshot()
    self.assertEqual(s.call(start())[0]["code"],BAD_STATE);self.assertEqual(s.snapshot(),before)
  s.restore(baseline)
  good=s.state;s.state=Buffer(STATE-1,fill=0xDD);self.assertEqual(s.call(finish())[0]["code"],BAD_STATE);s.state=good
 def test_08_foreign_extent_null_wrap_and_alias_guards(self):
  s=Stream(self.lib);source=Buffer(bytes.fromhex(start()["wire_hex"]));meta=Buffer(META);data=Buffer(8)
  bs=[s.state,s.pool,source,meta,data];flat=argv(bs);before=[b.bytes() for b in bs]
  for i in range(5):
   for ptr,size,status in [(flat[2*i],MAX+1,1),(C.c_void_p(0),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    args=flat.copy();args[2*i:2*i+2]=[ptr,size]
    self.assertEqual(self.lib.pc_bedrock_stream_event(*args),status<<32)
    self.assertEqual([b.bytes() for b in bs],before)
  for i in range(5):
   for j in range(i+1,5):
    args=flat.copy();args[2*j:2*j+2]=[C.c_void_p(bs[i].ptr.value+1),1]
    self.assertEqual(self.lib.pc_bedrock_stream_event(*args),4<<32)
    self.assertEqual([b.bytes() for b in bs],before)
  for b in bs:b.assert_canaries()
 def test_09_receipt_and_deterministic_expansion(self):
  r=self.lib.hia_receipt["artifacts"]["shared"];claims=r["claims"]
  self.assertTrue(claims["direct_machine_code"])
  for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(claims[key])
  self.assertTrue(set(r["binary_inventory"]["unresolved_imports"])<=set(("abort","calloc","malloc","free","memcpy","memmove","memset")))
  subprocess.run([sys.executable,"-B",str(HERE.parent/"services/generate_bedrock_stream.py"),"--check"],check=True,capture_output=True,text=True)

 def test_10_allocation_failures_clear_and_release_temporary_storage(self):
  cc=shutil.which("cc") or shutil.which("gcc")
  self.assertIsNotNone(cc,"allocator qualification requires a test-only C compiler")
  with tempfile.TemporaryDirectory(prefix="bedrock-stream-allocation-") as td:
   directory=Path(td);source=directory/"allocator.c";library=directory/"allocator.so";source.write_text(ALLOCATOR_C)
   subprocess.run([cc,"-shared","-fPIC","-O2","-Wall","-Wextra","-Werror",str(source),"-o",str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,"-B",str(Path(__file__).resolve()),"--allocation-probe"],env=env,capture_output=True,text=True,timeout=120)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout)
   evidence=json.loads(result.stdout);self.assertEqual(evidence["status"],"PASS")
   self.assertEqual(evidence["dirty_frees"],0);self.assertEqual(evidence["live_owners"],0)
   self.assertEqual(len(evidence["paths"]),15);self.assertGreaterEqual(evidence["fault_cases"],100)

# The interposer arms only around a direct HIA call. It contains no parser,
# protocol state machine, or production dispatch.
from test_aws_sigv4_native import ALLOCATOR_C as SHARED_ALLOCATOR_C
ALLOCATOR_C=SHARED_ALLOCATOR_C.split("typedef uint64_t (*F4)")[0]+r"""
typedef uint64_t (*F8)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*F10)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t stream_fault_call(void *fn,const uint64_t *a,uint64_t kind,uint64_t fail,uint64_t *stats) {
    for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
    fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
    uint64_t result;
    if(kind==1)result=((F8)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
        (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7]);
    else result=((F10)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
        (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9]);
    armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
    return result;
}
"""
def allocation_probe():
 lib=load_module("services/bedrock_stream");shim=C.CDLL(None).stream_fault_call
 shim.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];shim.restype=C.c_uint64
 paths=[
  ("message_start",[],start(),{}),
  ("tool_start",[start()],tool(0),{}),
  ("text",[start()],delta(0,"x"),{}),
  ("tool_input",[start(),tool(0)],tool_input(0,'{"x":1}'),{}),
  ("thought",[start()],reasoning(0,"text","why"),{}),
  ("signature",[start(),reasoning(0,"text","why")],reasoning(0,"signature","sig"),{}),
  ("redacted",[start()],reasoning(0,"redactedContent","AAH/"),{}),
  ("tool_stop",[start(),tool(0),tool_input(0,'{"x":1}')],close(0),{}),
  ("checkpoint",[start(),reasoning(0,"signature","sig")],close(0),{}),
  ("usage",[start(),stop()],usage(inputTokens=1,outputTokens=2,cacheReadInputTokens=3,cacheWriteInputTokens=4),{}),
  ("finish",[start(),delta(0,"x"),close(0),stop()],finish(),{}),
  ("unsupported",[start()],e("unknown",{}),{}),
  ("invalid_json",[start()],e("metadata",b"\xff"),{}),
  ("backpressure",[start()],delta(0,"x"),dict(metacap=0)),
  ("output_limit",[start()],delta(0,"xx"),dict(max_output=0)),
 ]
 reports=[];faults=0
 for label,prefix,action,options in paths:
  stream=Stream(lib,256,max_output=options.get("max_output",MAX))
  for initial in prefix:
   result,_=stream.call(initial);assert result["ok"],(label,result)
  snapshot=stream.snapshot()
  def invoke(fail):
   stream.restore(snapshot);out=Buffer(options.get("metacap",META),fill=0xA5);data=Buffer(256,fill=0xC7)
   final=bool(action.get("finish"))
   if final:bs=[stream.state,stream.pool,out,data];fn=lib.pc_bedrock_stream_finish
   else:source=Buffer(bytes.fromhex(action["wire_hex"]));bs=[stream.state,stream.pool,source,out,data];fn=lib.pc_bedrock_stream_event
   before=[b.bytes() for b in bs];values=argv(bs)
   flat=[x.value if isinstance(x,C.c_void_p) else x for x in values]
   vector=(C.c_uint64*len(flat))(*flat);stats=(C.c_uint64*6)()
   result=shim(C.cast(fn,C.c_void_p),vector,int(final),fail,stats)
   assert stats[1]==stats[2] and stats[3]==stats[4]==0,(label,fail,result,list(stats))
   for b in bs:b.assert_canaries()
   if fail:
    assert result==ALLOC,(label,fail,result,list(stats))
    assert [b.bytes() for b in bs]==before,(label,fail,"caller changed")
   elif result>=0x80000000:
    assert out.bytes()==before[-2] and data.bytes()==before[-1]
   return result,list(stats)
  result,stats=invoke(0)
  expected={"unsupported":0x80000301,"invalid_json":PROTOCOL,"backpressure":SMALL,"output_limit":OUTPUT_LIMIT}.get(label)
  if expected is None:assert result<0x80000000,(label,result)
  else:assert result==expected,(label,result)
  for fail in range(1,stats[0]+1):invoke(fail);faults+=1
  reports.append(dict(path=label,allocations=stats[0],peak=stats[5]))
 print(json.dumps(dict(status="PASS",paths=reports,fault_cases=faults,dirty_frees=0,live_owners=0)))
if __name__=="__main__":
 if sys.argv[1:]==["--allocation-probe"]:allocation_probe()
 else:unittest.main()
