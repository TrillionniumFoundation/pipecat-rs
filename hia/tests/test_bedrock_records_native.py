"""Native received-chunk/prelude/decoder composition and original run_stream evidence."""
from __future__ import annotations
import ctypes as C
import gzip,hashlib,json,os,random,shutil,struct,subprocess,sys,tempfile,tomllib,unittest
from pathlib import Path
from native import Buffer,load_module
from build_bedrock_records_oracle import cases,input_line,probe_source
from build_bedrock_stream_oracle import start,delta,reasoning,tool,tool_input,close,stop,e
from test_bedrock_stream_native import decode,argv,words
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
MAX=1<<20
ACC,DECODER,PROGRESS,META=96,33024,32,33056
BAD_STATE,BUSY,TERMINAL,CANCELLED,SMALL,ALLOC=range(0x80000601,0x80000607)
RESPONSE_LIMIT,PRELUDE,TRUNCATED=0x80000610,0x80000611,0x80000612
def wb(a):return bytes.fromhex(a["wire_hex"])
class Records:
 def __init__(self,lib,framecap=8192,poolcap=8192,max_event=MAX,max_output=MAX,max_response=64*MAX):
  self.lib=lib;self.acc=Buffer(ACC+7,fill=0xD1);self.decoder=Buffer(DECODER+7,fill=0xD2)
  self.frame=Buffer(framecap,fill=0xE1);self.pool=Buffer(poolcap,fill=0xE2)
  code=lib.pc_bedrock_records_init(*argv([self.acc,self.decoder,self.pool]),max_event,max_output,max_response)
  assert code==0
  assert self.acc.bytes()[ACC:]==b"\xd1"*7 and self.decoder.bytes()[DECODER:]==b"\xd2"*7
  assert self.pool.bytes()==bytes(poolcap) and self.frame.bytes()==b"\xe1"*framecap
  self.chunk=Buffer(b"");self.last_progress=None
 def state_buffers(self):return [self.acc,self.frame,self.decoder,self.pool]
 def snapshot(self):return [b.bytes() for b in self.state_buffers()]
 def restore(self,snapshot):
  for b,v in zip(self.state_buffers(),snapshot):C.memmove(b.ptr,v,len(v))
 def begin(self,raw):
  candidate=Buffer(raw);before=self.snapshot();source=candidate.bytes()
  result=self.lib.pc_bedrock_records_begin(*argv([self.acc,candidate]))
  assert candidate.bytes()==source
  if result==0:self.chunk=candidate
  for b in self.state_buffers()+[candidate]:b.assert_canaries()
  if result>=0x80000000:
   expected=before.copy()
   if result==RESPONSE_LIMIT:
    v=bytearray(expected[0]);struct.pack_into("<I",v,8,3);struct.pack_into("<I",v,80,result);expected[0]=bytes(v)
   assert self.snapshot()==expected
  return result
 def call(self,final=False,metacap=META+9,datacap=None,progresscap=PROGRESS+7):
  if datacap is None:datacap=min(MAX,self.pool.size+9)
  meta,data,progress=Buffer(metacap,fill=0xA5),Buffer(datacap,fill=0xC7),Buffer(progresscap,fill=0xB3)
  before=self.snapshot();source=self.chunk.bytes()
  if final:
   bs=[self.acc,self.frame,self.decoder,self.pool,meta,data,progress]
   result=self.lib.pc_bedrock_records_finish(*argv(bs))
  else:
   bs=[self.acc,self.frame,self.chunk,self.decoder,self.pool,meta,data,progress]
   result=self.lib.pc_bedrock_records_feed(*argv(bs))
  for b in bs:b.assert_canaries()
  assert self.chunk.bytes()==source
  assert self.acc.bytes()[ACC:]==before[0][ACC:] and self.decoder.bytes()[DECODER:]==before[2][DECODER:]
  if result>=0x80000000:
   assert meta.bytes()==b"\xa5"*metacap and data.bytes()==b"\xc7"*datacap and progress.bytes()==b"\xb3"*progresscap
   if result>>32 or result in (SMALL,ALLOC,BAD_STATE,BUSY,TERMINAL,CANCELLED):assert self.snapshot()==before
   else:
    expected=bytearray(before[0]);struct.pack_into("<I",expected,8,3);struct.pack_into("<I",expected,80,result)
    assert self.acc.bytes()==bytes(expected) and self.frame.bytes()==before[1] and self.pool.bytes()==before[3]
   return result,[],bs
  cursor,length,used,target,events,ready=words(progress.bytes(),0,6);total=struct.unpack_from("<Q",progress.bytes(),24)[0]
  assert progress.bytes()[32:]==b"\xb3"*(progresscap-32)
  assert cursor==words(self.acc.bytes(),24)[0] and length==words(self.acc.bytes(),20)[0]
  assert used==words(self.acc.bytes(),16)[0] and target==words(self.acc.bytes(),12)[0]
  assert total==struct.unpack_from("<Q",self.acc.bytes(),32)[0]
  self.last_progress=(cursor,length,used,target,events,ready,total)
  if result==0:
   assert not final and cursor==length and events==ready==0
   assert meta.bytes()==b"\xa5"*metacap and data.bytes()==b"\xc7"*datacap
   assert self.frame.bytes()[used:]==before[1][used:] and self.decoder.bytes()==before[2] and self.pool.bytes()==before[3]
   return result,[],bs
  assert result==(2 if final else 1) and ready==int(not final)
  observed,metabytes,databytes=decode(meta.bytes(),data.bytes(),events)
  assert meta.bytes()[metabytes:]==b"\xa5"*(metacap-metabytes) and data.bytes()[databytes:]==b"\xc7"*(datacap-databytes)
  oldused=words(before[0],16)[0]
  assert self.frame.bytes()[:oldused]==bytes(oldused) and self.frame.bytes()[oldused:]==before[1][oldused:]
  return result,observed["events"],bs
 def cancel(self):
  return self.lib.pc_bedrock_records_cancel(*argv(self.state_buffers()))

class BedrockRecordsTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module("services/bedrock_records")
  cls.fixture=json.loads(gzip.decompress((HERE/"data/bedrock_records_original.json.gz").read_bytes()))
 def test_01_original_method_spans_lock_and_transcripts(self):
  r=self.fixture["receipt"];self.assertTrue(r["test_only"])
  for source in r["sources"]:self.assertEqual(hashlib.sha256((ROOT/source["path"]).read_bytes()).hexdigest(),source["sha256"])
  source,spans=probe_source();self.assertEqual(spans,r["probe_spans"])
  self.assertEqual(hashlib.sha256(source.encode()).hexdigest(),r["probe_sha256"])
  self.assertEqual(hashlib.sha256((HERE/"bedrock_records_oracle.rs").read_bytes()).hexdigest(),r["bridge_sha256"])
  lock={(p["name"],p["version"]):p for p in tomllib.loads((ROOT/"rust/Cargo.lock").read_text())["package"]}
  for p in r["dependencies"]:
   self.assertIn((p["name"],p["version"]),lock)
   for k in ("source","checksum"):self.assertEqual(p.get(k),lock[(p["name"],p["version"])].get(k))
  self.assertTrue(r["rustc"].startswith("rustc 1.99.1 "))
  transcript="\n".join(input_line(c) for c in self.fixture["cases"])+"\n"
  self.assertEqual(hashlib.sha256(transcript.encode()).hexdigest(),r["input_sha256"])
  output=self.fixture["original_output"]
  self.assertEqual(hashlib.sha256(output.encode()).hexdigest(),r["output_sha256"])
  self.assertEqual([json.loads(x) for x in output.splitlines()],[c["original"] for c in self.fixture["cases"]])
  self.assertEqual([input_line(c) for c in cases()],[input_line(c) for c in self.fixture["cases"]])
 def test_02_all_original_chunk_sequences(self):
  for c in self.fixture["cases"]:
   with self.subTest(label=c["label"]):
    cap=MAX if c["label"] in ("full-chunk","full-record") else 8192
    stream=Records(self.lib,cap,cap,c["max_event"],c["max_output"],c["max_response"])
    events=[];failure=None
    for raw in c["chunks_hex"]:
     code=stream.begin(bytes.fromhex(raw))
     if code>=0x80000000:failure=code;break
     while True:
      code,produced,_=stream.call();events+=produced
      if code>=0x80000000:failure=code;break
      if code==0:break
     if failure is not None:break
    if failure is None:
     code,produced,_=stream.call(final=True);events+=produced
     if code>=0x80000000:failure=code
    expected=c["original"]
    self.assertEqual(events,expected["events"])
    terminal=expected["terminal"]
    self.assertEqual(failure,None if terminal["ok"] else terminal["code"])

 def test_03_whole_chunk_admission_and_published_event_order(self):
  first,second=wb(start()),wb(delta(0,"kept"));bad=bytearray(wb(close(0)));bad[-1]^=1;raw=first+second+bad
  s=Records(self.lib,max_response=len(raw)-1)
  self.assertEqual(s.begin(raw),RESPONSE_LIMIT)
  self.assertEqual(struct.unpack_from("<Q",s.acc.bytes(),32)[0],0)
  self.assertEqual(words(s.decoder.bytes(),8)[0],0)
  s=Records(self.lib,max_response=len(raw));self.assertEqual(s.begin(raw),0)
  self.assertEqual(struct.unpack_from("<Q",s.acc.bytes(),32)[0],len(raw))
  before=s.snapshot();self.assertEqual(s.begin(b"x"),BUSY);self.assertEqual(s.snapshot(),before)
  code,events,_=s.call();self.assertEqual(code,1);self.assertEqual(events,[dict(kind="started")])
  self.assertEqual(s.last_progress[:2],(len(first),len(raw)))
  code,next_events,_=s.call();events+=next_events
  self.assertEqual(code,1);self.assertEqual(s.last_progress[0],len(first)+len(second))
  self.assertEqual(events,[dict(kind="started"),dict(kind="content_started"),dict(kind="text_delta",text_hex=b"kept".hex())])
  code,produced,_=s.call();self.assertEqual(code,0x80000201);self.assertEqual(produced,[])
  self.assertEqual(words(s.acc.bytes(),8)[0],3)
  self.assertEqual(struct.unpack_from("<2Q",s.acc.bytes(),64),(2,3))
  self.assertEqual(s.call()[0],TERMINAL)
 def test_04_prelude_capacity_and_split_record_retry(self):
  raw=wb(start());s=Records(self.lib,framecap=11)
  self.assertEqual(s.begin(raw[:2]),0);before=s.snapshot()
  self.assertEqual(s.call()[0],SMALL);self.assertEqual(s.snapshot(),before)
  s.frame=Buffer(12,fill=0xE1)
  self.assertEqual(s.call()[0],0);self.assertEqual(s.last_progress[2:4],(2,12))
  self.assertEqual(s.begin(raw[2:12]),0);before=s.snapshot()
  self.assertEqual(s.call()[0],SMALL);self.assertEqual(s.snapshot(),before)
  grown=Buffer(len(raw),fill=0xE1);C.memmove(grown.ptr,s.frame.bytes(),s.frame.size);s.frame=grown
  self.assertEqual(s.call()[0],0);self.assertEqual(s.last_progress[2:4],(12,len(raw)))
  self.assertEqual(s.begin(raw[12:]),0)
  code,events,_=s.call();self.assertEqual(code,1);self.assertEqual(events,[dict(kind="started")])
  self.assertEqual(s.last_progress[2:4],(0,12));self.assertEqual(s.call()[0],0)
 def test_05_retained_and_output_backpressure_preserve_retry(self):
  raw=b"".join(wb(x) for x in [start(),delta(0,"abcdefgh"),close(0),stop()])
  s=Records(self.lib,poolcap=3,max_output=64);s.begin(raw);self.assertEqual(s.call()[0],1)
  before=s.snapshot();self.assertEqual(s.call()[0],SMALL);self.assertEqual(s.snapshot(),before)
  larger=Buffer(8,fill=0xE2);C.memmove(larger.ptr,s.pool.bytes(),s.pool.size);s.pool=larger
  before=s.snapshot()
  for mc,dc,pc in [(287,8,32),(288,7,32),(288,8,31)]:
   self.assertEqual(s.call(metacap=mc,datacap=dc,progresscap=pc)[0],SMALL);self.assertEqual(s.snapshot(),before)
  code,events,_=s.call(metacap=288,datacap=8,progresscap=32)
  self.assertEqual(code,1);self.assertEqual(events,[dict(kind="content_started"),dict(kind="text_delta",text_hex=b"abcdefgh".hex())])
  self.assertEqual(s.call(metacap=160,datacap=0)[0],1)
  self.assertEqual(s.call(metacap=160,datacap=0)[0],1)
  self.assertEqual(s.call(metacap=0,datacap=0)[0],0)
  before=s.snapshot()
  for mc,dc in [(255,8),(256,7)]:
   self.assertEqual(s.call(final=True,metacap=mc,datacap=dc)[0],SMALL);self.assertEqual(s.snapshot(),before)
  code,events,_=s.call(final=True,metacap=256,datacap=8)
  self.assertEqual(code,2);self.assertEqual(events[0]["blocks"],[dict(kind="text",text_hex=b"abcdefgh".hex())])
  self.assertEqual(s.pool.bytes(),bytes(8));self.assertEqual(words(s.acc.bytes(),8)[0],2)

 def test_06_active_chunk_and_truncated_eof_precede_decoder_finish(self):
  s=Records(self.lib);s.begin(wb(start())+wb(stop()));before=s.snapshot()
  self.assertEqual(s.call(final=True)[0],BUSY);self.assertEqual(s.snapshot(),before)
  while s.call()[0]==1:pass
  self.assertEqual(s.call(final=True)[0],2)
  s=Records(self.lib);s.begin(wb(start())+wb(stop())+b"\x00")
  published=[]
  while True:
   code,events,_=s.call();published+=events
   if code==0:break
  self.assertEqual(published,[dict(kind="started")]);before_decoder=s.decoder.bytes()
  self.assertEqual(s.call(final=True)[0],TRUNCATED);self.assertEqual(s.decoder.bytes(),before_decoder)
  self.assertEqual(s.begin(b""),TERMINAL)
 def test_07_cancel_clears_unpublished_state_and_is_idempotent(self):
  s=Records(self.lib);s.begin(wb(start())+wb(delta(0,"kept")));published=[]
  while True:
   code,events,_=s.call();published+=events
   if code==0:break
  s.begin(wb(close(0))[:5]);self.assertEqual(s.call()[0],0);before=s.snapshot()
  self.assertEqual(s.cancel(),0)
  self.assertEqual(words(s.acc.bytes(),8,3),(4,12,0));self.assertEqual(words(s.acc.bytes(),80)[0],CANCELLED)
  self.assertEqual(words(s.decoder.bytes(),8)[0],8);self.assertEqual(words(s.decoder.bytes(),32)[0],0)
  self.assertEqual(s.frame.bytes()[:5],bytes(5));self.assertEqual(s.frame.bytes()[5:],before[1][5:])
  self.assertEqual(s.pool.bytes()[:4],bytes(4));self.assertEqual(s.pool.bytes()[4:],before[3][4:])
  self.assertEqual(published,[dict(kind="started"),dict(kind="content_started"),dict(kind="text_delta",text_hex=b"kept".hex())])
  old=s.snapshot();self.assertEqual(s.cancel(),0);self.assertEqual(s.snapshot(),old)
  self.assertEqual(s.begin(b""),CANCELLED);self.assertEqual(s.call()[0],CANCELLED);self.assertEqual(s.call(final=True)[0],CANCELLED)
  done=Records(self.lib);done.begin(wb(start())+wb(stop()))
  while done.call()[0]==1:pass
  self.assertEqual(done.call(final=True)[0],2);old=done.snapshot();self.assertEqual(done.cancel(),0);self.assertEqual(done.snapshot(),old)
 def test_08_all_eight_foreign_ranges_and_overlap_pairs(self):
  s=Records(self.lib);s.begin(wb(start()));meta,data,progress=Buffer(META),Buffer(16),Buffer(PROGRESS)
  bs=[s.acc,s.frame,s.chunk,s.decoder,s.pool,meta,data,progress];flat=argv(bs);before=[b.bytes() for b in bs]
  for i in range(8):
   for ptr,size,status in [(bs[i].ptr,MAX+1,1),(C.c_void_p(0),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    args=flat.copy();args[2*i:2*i+2]=[ptr,size]
    self.assertEqual(self.lib.pc_bedrock_records_feed(*args),status<<32)
    self.assertEqual([b.bytes() for b in bs],before)
  for i in range(8):
   for j in range(i+1,8):
    args=flat.copy();args[2*j:2*j+2]=[C.c_void_p(bs[i].ptr.value+1),1]
    self.assertEqual(self.lib.pc_bedrock_records_feed(*args),4<<32)
    self.assertEqual([b.bytes() for b in bs],before)
  for b in bs:b.assert_canaries()
 def test_09_state_binding_and_cursor_admission(self):
  s=Records(self.lib);s.begin(wb(start()));baseline=s.snapshot()
  mutations=[(0,0),(4,2),(8,5),(12,13),(16,12),(20,MAX+1),(24,MAX),(8,0)]
  for offset,value in mutations:
   s.restore(baseline);raw=bytearray(s.acc.bytes());struct.pack_into("<I",raw,offset,value);C.memmove(s.acc.ptr,bytes(raw),len(raw));before=s.snapshot()
   self.assertEqual(s.call()[0],BAD_STATE);self.assertEqual(s.snapshot(),before)
  s.restore(baseline);raw=bytearray(s.decoder.bytes());struct.pack_into("<Q",raw,16,MAX+1);C.memmove(s.decoder.ptr,bytes(raw),len(raw))
  self.assertEqual(s.call()[0],BAD_STATE)
  s.restore(baseline);s.chunk=Buffer(b"x")
  self.assertEqual(s.call()[0],BAD_STATE)
 def test_10_direct_composition_and_regeneration(self):
  artifact=self.lib.hia_receipt["artifacts"]["shared"];claims=artifact["claims"]
  self.assertTrue(claims["direct_machine_code"])
  for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):self.assertFalse(claims[key])
  self.assertTrue(set(artifact["binary_inventory"]["unresolved_imports"])<=set(("abort","calloc","malloc","free","memcpy","memmove","memset")))
  subprocess.run([sys.executable,"-B",str(HERE.parent/"services/generate_bedrock_records.py"),"--check"],check=True,capture_output=True,text=True)

 def test_11_allocator_faults_preserve_transactions_and_clear_owners(self):
  cc=shutil.which("cc") or shutil.which("gcc");self.assertIsNotNone(cc)
  with tempfile.TemporaryDirectory(prefix="bedrock-records-allocation-") as td:
   directory=Path(td);source=directory/"allocator.c";library=directory/"allocator.so";source.write_text(ALLOCATOR_C)
   subprocess.run([cc,"-shared","-fPIC","-O2","-Wall","-Wextra","-Werror",str(source),"-o",str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,"-B",str(Path(__file__).resolve()),"--allocation-probe"],env=env,capture_output=True,text=True,timeout=120)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout)
   receipt=json.loads(result.stdout);self.assertEqual(receipt["status"],"PASS")
   self.assertEqual(receipt["dirty_frees"],0);self.assertEqual(receipt["live_owners"],0)
   self.assertEqual(len(receipt["paths"]),17);self.assertGreaterEqual(receipt["fault_cases"],100)

# A test-only shim arms allocation observation around exactly one native call.
# It contains no framing, parser, decoder, cancellation or production policy.
from test_aws_sigv4_native import ALLOCATOR_C as SHARED_ALLOCATOR_C
ALLOCATOR_C=SHARED_ALLOCATOR_C.split("typedef uint64_t (*F4)")[0]+r"""
typedef uint64_t (*F14)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*F16)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t records_fault_call(void *fn,const uint64_t *a,uint64_t final,uint64_t fail,uint64_t *stats){
    for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
    fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
    uint64_t result;
    if(final)result=((F14)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
        (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9],
        (void*)(uintptr_t)a[10],a[11],(void*)(uintptr_t)a[12],a[13]);
    else result=((F16)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
        (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9],
        (void*)(uintptr_t)a[10],a[11],(void*)(uintptr_t)a[12],a[13],(void*)(uintptr_t)a[14],a[15]);
    armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
    return result;
}
"""
def allocation_probe():
 lib=load_module("services/bedrock_records");shim=C.CDLL(None).records_fault_call
 shim.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];shim.restype=C.c_uint64
 first=wb(start());bad=bytearray(first);bad[-1]^=1
 prior=[wb(start())]
 complete=b"".join(wb(x) for x in [start(),delta(0,"text"),close(0),stop()])
 paths=[
  ("prefix",[],first[:2],0,{},0),
  ("prelude",[],first[:12],0,{},0),
  ("message",[],first,0,{},1),
  ("continuation",[first[:20]],first[20:],0,{},1),
  ("text",prior,wb(delta(0,"secret")),0,{},1),
  ("tool_start",prior,wb(tool(0)),0,{},1),
  ("redacted",prior,wb(reasoning(0,"redactedContent","AAH/")),0,{},1),
  ("checkpoint",[first+wb(reasoning(0,"signature","sig"))],wb(close(0)),0,{},1),
  ("bad_prelude",[],bytes(12),0,{},PRELUDE),
  ("bad_crc",[],bytes(bad),0,{},0x80000201),
  ("output_backpressure",prior,wb(delta(0,"secret")),0,dict(metacap=0),SMALL),
  ("retained_backpressure",prior,wb(delta(0,"secret")),0,dict(poolcap=1),SMALL),
  ("output_limit",prior,wb(delta(0,"secret")),0,dict(max_output=0),0x80000202),
  ("finish",[complete],None,1,{},2),
  ("tool_finish",[first+wb(tool(0))+wb(close(0))+wb(stop())],None,1,{},0x80000203),
  ("truncated",[first+wb(stop())+b"\x00"],None,1,{},TRUNCATED),
  ("frame_backpressure",[],first[:2],0,dict(framecap=11),SMALL)]
 reports=[];faults=0
 for label,previous,current,final,options,expected in paths:
  s=Records(lib,framecap=options.get("framecap",8192),poolcap=options.get("poolcap",8192),max_output=options.get("max_output",MAX))
  for raw in previous:
   assert s.begin(raw)==0
   while True:
    code,_,_=s.call();assert code in (0,1),(label,code)
    if code==0:break
  if current is not None:assert s.begin(current)==0
  snapshot=s.snapshot()
  def invoke(fail):
   s.restore(snapshot);meta=Buffer(options.get("metacap",META),fill=0xA5);data=Buffer(8192,fill=0xC7);progress=Buffer(PROGRESS,fill=0xB3)
   bs=[s.acc,s.frame]+([] if final else [s.chunk])+[s.decoder,s.pool,meta,data,progress]
   values=argv(bs);flat=[x.value if isinstance(x,C.c_void_p) else x for x in values]
   vector=(C.c_uint64*len(flat))(*flat);stats=(C.c_uint64*6)();before=[b.bytes() for b in bs]
   fn=lib.pc_bedrock_records_finish if final else lib.pc_bedrock_records_feed
   result=shim(C.cast(fn,C.c_void_p),vector,final,fail,stats)
   assert stats[1]==stats[2] and stats[3]==stats[4]==0,(label,fail,result,list(stats))
   for b in bs:b.assert_canaries()
   assert result==(ALLOC if fail else expected),(label,fail,result,expected,list(stats))
   if fail or result==SMALL:assert [b.bytes() for b in bs]==before,(label,fail,"caller changed")
   return list(stats)
  stats=invoke(0)
  for fail in range(1,stats[0]+1):invoke(fail);faults+=1
  reports.append(dict(path=label,allocations=stats[0],peak=stats[5]))
 print(json.dumps(dict(status="PASS",paths=reports,fault_cases=faults,dirty_frees=0,live_owners=0)))
if __name__=="__main__":
 if sys.argv[1:]==["--allocation-probe"]:allocation_probe()
 else:unittest.main()
