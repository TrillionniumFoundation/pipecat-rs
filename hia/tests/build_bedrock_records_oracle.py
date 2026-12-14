#!/usr/bin/env python3
"""Build the full original crate and verbatim run_stream with synthetic received chunks."""
from __future__ import annotations
import argparse,gzip,hashlib,io,json,os,random,shutil,struct,subprocess,tomllib,zlib
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
CLIENT=ROOT/"rust/crates/pipecat-aws-bedrock/src/client.rs"
MAX=1<<20
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def input_line(c):return json.dumps({k:v for k,v in c.items() if k!="original"},ensure_ascii=False,separators=(",",":"),sort_keys=True)



def cases():
 from build_bedrock_stream_oracle import wire,start,delta,reasoning,tool,tool_input,close,stop,usage,e
 def wb(a):return bytes.fromhex(a["wire_hex"])
 out=[]
 def add(label,chunks,max_event=MAX,max_output=MAX,max_response=64*MAX):
  out.append(dict(label=label,chunks_hex=[x.hex() for x in chunks],max_event=max_event,max_output=max_output,max_response=max_response))
 base=[start(),delta(0,"é中😀"),close(0),stop(),usage(inputTokens=1,outputTokens=2)]
 wiredata=b"".join(wb(x) for x in base)
 add("one-chunk", [wiredata])
 add("one-record-per-chunk",[wb(x) for x in base])
 add("one-byte-chunks",[bytes([x]) for x in wiredata])
 add("empty-chunks",[b"",wb(base[0]),b"",b"".join(wb(x) for x in base[1:]),b""])
 for cut in range(len(wiredata)+1):add("every-cut-"+str(cut),[wiredata[:cut],wiredata[cut:]])
 for width in [2,3,4,7,8,11,12,13,15,16,31,63,64,127,256]:
  add("width-"+str(width),[wiredata[i:i+width] for i in range(0,len(wiredata),width)])
 content=[start(),tool(2,"T","N"),reasoning(1,"text","r"),delta(0,"a"),tool_input(2,'{"x":'),delta(0,"b"),
  reasoning(1,"signature","S"),tool_input(2,'1}'),close(1),close(2),close(0),stop("tool_use"),
  usage(inputTokens=(1<<64)-1,outputTokens=1)]
 complexdata=b"".join(wb(x) for x in content)
 rng=random.Random(0x5245434F524453)
 for i in range(96):
  cuts=[0]+sorted({rng.randrange(len(complexdata)+1) for _ in range(rng.randrange(0,40))})+[len(complexdata)]
  add("seeded-interleave-"+str(i),[complexdata[a:b] for a,b in zip(cuts,cuts[1:])])
 for actions in [
  [],[start()],[start(),delta(0,"x")],[start(),delta(0,"x"),close(0)],[start(),tool(0),close(0),stop()],
  [start(),reasoning(0,"signature","s"),close(0),stop()],[start(),reasoning(0,"redactedContent","AAE="),close(0),stop()],
  [start(),delta(0,"x"),e("unknown",{})],[start(),delta(0,"x"),e("metadata",b"not json")],
  [start(),delta(0,"x"),e("",b"\xff",[(":message-type",7,b"exception"),(":exception-type",7,b"throttlingException")])]]:
  chunks=[wb(x) for x in actions];add("semantics-"+str(len(out)),chunks)
  if chunks:add("semantics-one-chunk-"+str(len(out)),[b"".join(chunks)])
 # Already-published events survive a later bad record; a whole incoming chunk
 # size failure happens before any record in that chunk is dispatched.
 bad=bytearray(wb(delta(0,"bad")));bad[-1]^=1
 prefix=wb(start())+wb(delta(0,"kept"))
 for chunks in [[prefix,bytes(bad)],[prefix+bytes(bad)],[wb(start()),wb(delta(0,"kept"))+bytes(bad)]]:
  add("later-crc-"+str(len(out)),chunks)
  total=sum(map(len,chunks))
  for cap in [0,len(chunks[0])-1,len(chunks[0]),total-1,total]:
   add("chunk-response-order-"+str(len(out)),chunks,max_response=cap)
 for eventcap in [0,11,12,15,16,len(wb(start()))-1,len(wb(start())),MAX,(1<<64)-1]:
  add("event-limit-"+str(eventcap),[wiredata],max_event=eventcap)
 for outputcap in [0,1,2,3,8,9,MAX,(1<<64)-1]:
  add("output-limit-"+str(outputcap),[wiredata],max_output=outputcap)
 for size in [0,1,2,4,8,11,12,13,15,len(wb(start()))-1]:
  add("truncated-only-"+str(size),[wb(start())[:size]])
  add("truncated-after-published-"+str(size),[prefix+wb(close(0))[:size]])
 for cut in range(12):
  pre=bytearray(wb(start())[:12]);pre[cut]^=1
  add("bad-prelude-"+str(cut),[prefix,bytes(pre)])
 def prelude(total,headers):
  b=struct.pack(">II",total,headers);return b+struct.pack(">I",zlib.crc32(b))
 for total,headers in [(0,0),(15,0),(16,1),(16,0),(MAX+1,0),(0xffffffff,0),(131089,131073)]:
  add("declared-"+str(total)+"-"+str(headers),[prelude(total,headers)])
 add("response-limit-u64max",[wiredata],max_response=(1<<64)-1)
 # Exact 1MiB incoming chunk, many records, bounded retained text.
 pad=MAX-len(wiredata)-len(wb(delta(0,"")))
 # This variant uses a separate large text stream so messageStop is last.
 opening=wb(start());closing=wb(close(0))+wb(stop())
 overhead=len(opening)+len(closing)+len(wb(delta(0,"")))
 full=opening+wb(delta(0,"a"*(MAX-overhead)))+closing
 assert len(full)==MAX
 add("full-chunk",[full])
 giant=wb(delta(0,"a"*(MAX-len(wb(delta(0,""))))))
 assert len(giant)==MAX
 add("full-record",[opening,giant[:12],giant[12:-1],giant[-1:]+closing])
 return out
def source_snapshot():
 result=[]
 for name in ["pipecat-core","pipecat-services","pipecat-aws-common","pipecat-aws-bedrock"]:
  directory=ROOT/"rust/crates"/name
  for path in sorted([directory/"Cargo.toml",*directory.rglob("*.rs")]):
   result.append(dict(path=str(path.relative_to(ROOT)),sha256=digest(path)))
 for path in [ROOT/"rust/Cargo.toml",ROOT/"rust/Cargo.lock"]:
  result.append(dict(path=str(path.relative_to(ROOT)),sha256=digest(path)))
 return result



def function_span(raw,marker):
 start=raw.index(marker);opening=raw.index(b"{",start);depth=0;quoted=False;escape=False
 for at in range(opening,len(raw)):
  byte=raw[at]
  if quoted:
   if escape:escape=False
   elif byte==92:escape=True
   elif byte==34:quoted=False
   continue
  if byte==34:quoted=True
  elif byte==123:depth+=1
  elif byte==125:
   depth-=1
   if depth==0:return start,at+1
 raise ValueError("unbalanced original function")
def probe_source():
 raw=CLIENT.read_bytes();spans=[];texts={}
 for name,marker in [("protocol",b"fn protocol("),("transport",b"fn transport("),("run_stream",b"    async fn run_stream(")]:
  start,end=function_span(raw,marker);text=raw[start:end].decode()
  spans.append(dict(name=name,start=start,end=end,sha256=hashlib.sha256(raw[start:end]).hexdigest()));texts[name]=text
 source='''use futures_util::StreamExt;
use pipecat_aws_bedrock::{BedrockLimits,CompletionRequest};
use pipecat_aws_bedrock::protocol::{BedrockEvent,ConverseDecoder};
use pipecat_services::ServiceError;
use tokio::sync::mpsc;
use std::time::Duration;
struct ProbeConfig { limits:BedrockLimits }
struct Probe { config:ProbeConfig, chunks:Vec<Vec<u8>> }
struct ReadyResponse { chunks:Vec<Vec<u8>> }
impl ReadyResponse {
    fn bytes_stream(self)->impl futures_util::Stream<Item=Result<bytes::Bytes,reqwest::Error>> {
        futures_util::stream::iter(self.chunks.into_iter().map(|v|Ok::<_,reqwest::Error>(bytes::Bytes::from(v))))
    }
}
'''
 source+=texts["protocol"]+"\n"+texts["transport"]+"\n"
 source+='''impl Probe {
    async fn response(&self,_request:&CompletionRequest,_streaming:bool)->Result<ReadyResponse,ServiceError> {
        Ok(ReadyResponse{chunks:self.chunks.clone()})
    }
'''+texts["run_stream"]+"\n}\n"
 source+='''pub async fn run(chunks:Vec<Vec<u8>>,max_event:usize,max_output:usize,max_response:usize)
 ->(Result<(),ServiceError>,Vec<BedrockEvent>){
    let mut limits=BedrockLimits::default();
    limits.max_event_bytes=max_event;limits.max_output_bytes=max_output;limits.max_response_bytes=max_response;
    limits.idle_timeout=Duration::from_secs(60);
    let probe=Probe{config:ProbeConfig{limits},chunks};
    let request:CompletionRequest=serde_json::from_value(serde_json::json!({"model":"test","context":{"messages":[{"role":"user","content":"fixture"}]}})).unwrap();
    let(tx,mut rx)=mpsc::channel(2);
    let producer=probe.run_stream(request,tx);
    let consumer=async move{
        let mut events=vec![];
        while let Some(event)=rx.recv().await{events.push(event);}
        events
    };
    tokio::join!(producer,consumer)
}
'''
 return source,spans

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True)
 p.add_argument("--cargo",required=True);p.add_argument("--rustc",required=True);p.add_argument("--target-cache",type=Path)
 p.add_argument("--fixture",type=Path,default=HERE/"data/bedrock_records_original.json.gz")
 a=p.parse_args();output=a.output.resolve()
 if output.exists():p.error("--output must be new")
 bridge=HERE/"bedrock_records_oracle.rs";lock=ROOT/"rust/Cargo.lock"
 snapshot=source_snapshot();bridgehash=digest(bridge);source,spans=probe_source()
 pins={(x["name"],x["version"]):x for x in tomllib.loads(lock.read_text())["package"]}
 serde_versions=[v for n,v in pins if n=="serde_json"]
 if len(serde_versions)!=1:raise ValueError("ambiguous original serde_json pin")
 output.mkdir(parents=True);(output/"src").mkdir()
 shutil.copyfile(bridge,output/"src/main.rs");shutil.copyfile(lock,output/"Cargo.lock")
 (output/"src/records_probe.rs").write_text(source)
 manifest='[package]\nname="bedrock-records-oracle"\nversion="0.0.0"\nedition="2021"\n[dependencies]\n'
 for name in ["pipecat-aws-bedrock","pipecat-aws-common","pipecat-services"]:
  manifest+=name+"={path="+json.dumps(str(ROOT/"rust/crates"/name))+"}\n"
 manifest+='serde_json="='+serde_versions[0]+'"\n'
 for name in ["bytes","futures-util","reqwest","tokio"]:
  versions=[v for n,v in pins if n==name]
  if len(versions)!=1:raise ValueError("ambiguous dependency pin: "+name)
  if name=="tokio":manifest+=name+'={version="='+versions[0]+'",features=["rt","macros","sync","time"]}\n'
  elif name=="reqwest":manifest+=name+'={version="='+versions[0]+'",default-features=false}\n'
  else:manifest+=name+'="='+versions[0]+'"\n'
 (output/"Cargo.toml").write_text(manifest)
 if a.target_cache:shutil.copytree(a.target_cache,output/"target",copy_function=shutil.copy2)
 cargo,rustc=str(Path(a.cargo).resolve()),str(Path(a.rustc).resolve())
 env=dict(os.environ,RUSTC=rustc,CARGO_TARGET_DIR=str(output/"target"))
 command=[cargo,"build","--release","--offline"]
 result=subprocess.run(command,cwd=output,env=env,capture_output=True,text=True,timeout=600)
 if result.returncode:raise RuntimeError(result.stderr or result.stdout)
 dependencies=[]
 for x in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
  if x["name"]=="bedrock-records-oracle":continue
  pin=pins.get((x["name"],x["version"]))
  if pin is None or any(x.get(k)!=pin.get(k) for k in ["source","checksum"]):raise ValueError("dependency drift: "+repr(x))
  dependencies.append(x)
 if source_snapshot()!=snapshot or digest(bridge)!=bridgehash:raise ValueError("original sources changed during oracle build")
 artifact=output/"target/release/bedrock-records-oracle";data=cases()
 transcript="\n".join(input_line(c) for c in data)+"\n"
 result=subprocess.run([str(artifact)],input=transcript,capture_output=True,text=True,check=True,timeout=180)
 lines=result.stdout.splitlines()
 if len(lines)!=len(data):raise ValueError("oracle output count differs")
 for c,line in zip(data,lines):
  c["original"]=json.loads(line)
 receipt=dict(schema="pipecat.hia.bedrock-records-oracle-build.v1",test_only=True,
  sources=snapshot,original_client_sha256=digest(CLIENT),original_lock_sha256=digest(lock),
  bridge_sha256=bridgehash,probe_spans=spans,probe_sha256=hashlib.sha256(source.encode()).hexdigest(),artifact_sha256=digest(artifact),dependencies=dependencies,command=command,
  rustc=subprocess.check_output([rustc,"--version"],text=True).strip(),
  cargo=subprocess.check_output([cargo,"--version"],text=True).strip(),
  input_sha256=hashlib.sha256(transcript.encode()).hexdigest(),output_sha256=hashlib.sha256(result.stdout.encode()).hexdigest(),
  cases=len(data))
 (output/"bedrock-records-oracle.build.json").write_text(json.dumps(receipt,indent=2)+"\n")
 a.fixture.parent.mkdir(parents=True,exist_ok=True)
 payload=(json.dumps(dict(schema="pipecat.hia.bedrock-records-original.v1",receipt=receipt,cases=data,original_output=result.stdout),separators=(",",":"),ensure_ascii=False)+"\n").encode("utf-8")
 if a.fixture.suffix!=".gz":raise ValueError("--fixture must end in .gz")
 compressed=io.BytesIO()
 with gzip.GzipFile(filename="",mode="wb",fileobj=compressed,mtime=0) as archive:archive.write(payload)
 a.fixture.write_bytes(compressed.getvalue())
 print(json.dumps(dict(status="PASS",cases=len(data),fixture=str(a.fixture),
  raw_bytes=len(payload),raw_sha256=hashlib.sha256(payload).hexdigest(),compressed_bytes=len(compressed.getvalue()),
  original_client_sha256=digest(CLIENT),artifact_sha256=digest(artifact))))
if __name__=="__main__":main()
