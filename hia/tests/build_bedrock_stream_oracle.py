#!/usr/bin/env python3
"""Build the unchanged original Bedrock crate and retain complete decoder traces."""
from __future__ import annotations
import argparse,gzip,hashlib,io,json,os,random,shutil,struct,subprocess,tomllib,zlib
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
PROTOCOL=ROOT/"rust/crates/pipecat-aws-bedrock/src/protocol.rs"
MAX=1<<20
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def input_line(c):return json.dumps({k:v for k,v in c.items() if k!="original"},ensure_ascii=False,separators=(",",":"),sort_keys=True)

def wire(kind,payload=None,headers=None):
 if payload is None:payload={}
 if not isinstance(payload,bytes):payload=json.dumps(payload,ensure_ascii=False,separators=(",",":")).encode()
 if headers is None:headers=[(":message-type",7,b"event"),(":content-type",7,b"application/json"),(":event-type",7,kind.encode())]
 h=bytearray()
 for name,typ,value in headers:
  name=name.encode() if isinstance(name,str) else name
  value=value.encode() if isinstance(value,str) else value
  h+=bytes([len(name)])+name+bytes([typ])
  if typ in (6,7):h+=struct.pack(">H",len(value))+value
  else:h+=value
 pre=struct.pack(">II",16+len(h)+len(payload),len(h))
 b=pre+struct.pack(">I",zlib.crc32(pre))+h+payload
 return b+struct.pack(">I",zlib.crc32(b))
def e(kind,payload=None,headers=None):return {"wire_hex":wire(kind,payload,headers).hex()}
def start():return e("messageStart",{"role":"assistant"})
def delta(i,text):return e("contentBlockDelta",{"contentBlockIndex":i,"delta":{"text":text}})
def reasoning(i,field,value):return e("contentBlockDelta",{"contentBlockIndex":i,"delta":{"reasoningContent":{field:value}}})
def tool(i,id="id",name="name"):return e("contentBlockStart",{"contentBlockIndex":i,"start":{"toolUse":{"toolUseId":id,"name":name}}})
def tool_input(i,value):return e("contentBlockDelta",{"contentBlockIndex":i,"delta":{"toolUse":{"input":value}}})
def close(i):return e("contentBlockStop",{"contentBlockIndex":i})
def stop(reason="end_turn"):return e("messageStop",{"stopReason":reason})
def usage(**values):return e("metadata",{"usage":values})
def finish():return {"finish":True}
def cases():
 out=[]
 def add(label,actions,max_output=1<<20,max_event=1<<20):
  c=dict(label=label,max_event=max_event,max_output=max_output,actions=actions);out.append(c);return c
 def endbad(actions):return actions+[finish(),start()]
 for text in ["","plain","élève 中文 👩‍🔬","\0\r\n\t","a"*4096]:
  add("text-"+str(len(text)),[start(),delta(0,text),close(0),stop(),finish()])
 add("zero-output-empty",[start(),delta(0,""),close(0),stop(),finish()],0)
 add("empty-completion",[start(),stop(),finish()])
 add("finish-before-start-retry",[finish(),start(),finish(),delta(0,"x"),finish(),close(0),stop(),finish(),finish(),start()])
 add("explicit-empty-start",[start(),e("contentBlockStart",{"contentBlockIndex":0,"start":{}}),delta(0,"x"),close(0),stop(),finish()])
 add("out-of-order-text",[start(),delta(1,"b"),delta(0,"a"),delta(1,"c"),close(1),close(0),stop("stop_sequence"),finish()])
 add("interleaved-packed-fields",[start(),tool(2,"T","N"),reasoning(1,"text","r"),delta(0,"a"),tool_input(2,'{"x":'),delta(0,"b"),
  reasoning(1,"signature","S"),tool_input(2,'1}'),close(1),close(2),close(0),stop("tool_use"),finish()])
 add("reasoning-signature-checkpoint",[start(),reasoning(0,"text","think"),reasoning(0,"signature","sig"),reasoning(0,"signature","nature"),
  close(0),delta(1,"answer"),close(1),stop(),finish()])
 add("reasoning-empty-signature",[start(),reasoning(0,"signature",""),reasoning(0,"text","after empty"),close(0),stop(),finish()])
 add("reasoning-only-signature",[start(),reasoning(0,"signature","opaque"),close(0),stop(),finish()])
 add("reasoning-no-signature",[start(),reasoning(0,"text",""),close(0),stop(),finish()])
 add("redacted-segments",[start(),reasoning(0,"redactedContent",""),reasoning(0,"redactedContent","AAE="),reasoning(0,"redactedContent","/w=="),close(0),stop(),finish()])
 add("checkpoint-prefix-gap",[start(),reasoning(1,"signature","S"),close(1),delta(2,"b"),close(2),delta(0,"a"),close(0),stop(),finish()])
 add("tools-empty-input",[start(),tool(0),close(0),stop("tool_use"),finish()])

 for raw in ['{}',' {"x":[1,true,null,"é"]} ', '{"x":1,"x":2}', '{"a":1,"\\u0061":2}',
  '{"n":18446744073709551615}', '{"n":18446744073709551616}', '{"n":-0}', '{"n":1.0}', '{"n":1e308}',
  '{"s":"\\ud83d\\ude00"}']:
  cut=len(raw)//2
  add("tool-object-"+str(len(out)),[start(),tool(0,"I","N"),tool_input(0,raw[:cut]),tool_input(0,raw[cut:]),close(0),stop("tool_use"),finish()])
 for raw in ["null","[]","0","false",'"x"',"{","{}x",'{"n":1e309}','{"s":"\\ud800"}','{"x":[1,]}']:
  add("tool-invalid-"+str(len(out)),endbad([start(),tool(0),tool_input(0,raw),close(0)]))
 add("multi-tool",[start(),tool(1,"id1","name1"),tool(0,"id0","name0"),tool_input(0,"{}"),close(0),close(1),stop("tool_use"),finish()])
 for reason in ["end_turn","stop_sequence","tool_use","max_tokens","model_context_window_exceeded","guardrail_intervened","content_filtered",
  "malformed_tool_use","malformed_model_output","","other","x"*128,"x"*129,"é"*64,"é"*65,"\0"]:
  add("finish-reason-"+str(len(out)),endbad([start(),stop(reason)]))
 add("tool-without-tool-use",[start(),tool(0),close(0),stop(),finish(),start()])
 for values in [{},{"inputTokens":0,"outputTokens":0},{"inputTokens":0,"outputTokens":0,"cacheReadInputTokens":0,"cacheWriteInputTokens":0},
  {"inputTokens":1,"outputTokens":2},{"inputTokens":0,"outputTokens":0,"cacheReadInputTokens":3},
  {"inputTokens":1,"outputTokens":2,"cacheReadInputTokens":0,"cacheWriteInputTokens":4},
  {"inputTokens":(1<<64)-1,"outputTokens":1,"cacheReadInputTokens":(1<<64)-1,"cacheWriteInputTokens":0}]:
  add("usage-"+str(len(out)),[start(),stop(),usage(**values),finish()])
 for key in ["inputTokens","outputTokens","cacheReadInputTokens","cacheWriteInputTokens"]:
  for value in [None,False,"1",-1,1.0,1.5,1<<64,[],{}]:
   v={"inputTokens":1,"outputTokens":2};v[key]=value
   add("invalid-usage-"+key+"-"+str(len(out)),endbad([start(),stop(),usage(**v)]))
 for value in [None,False,[],1,"s"]:
  add("invalid-usage-root-"+str(len(out)),endbad([start(),stop(),e("metadata",{"usage":value})]))
 for literal in ["-0","0.0","1e0","18446744073709551615","18446744073709551616"]:
  add("usage-token-"+literal,endbad([start(),stop(),e("metadata",('{"usage":{"inputTokens":'+literal+',"outputTokens":0}}').encode())]))
 add("no-usage",[start(),stop(),e("metadata",{}),finish()])
 add("duplicate-metadata",endbad([start(),stop(),e("metadata",{}),e("metadata",{})]))
 add("metadata-before-stop",endbad([start(),e("metadata",{})]))
 for payload in [b'{"role":"user","role":"assistant"}',b'{"role":"bad","\\u0072ole":"assistant"}',b'{"role":"assistant","ignored":1e309}']:
  add("message-json-duplicates-"+str(len(out)),endbad([e("messageStart",payload),stop()]))
 for payload in [b'{"contentBlockIndex":0,"delta":{"text":"a","text":"b"}}',
  b'{"contentBlockIndex":0,"delta":{"text":"a","\\u0074ext":"b"}}',
  b'{"contentBlockIndex":0,"delta":{"x":0,"text":"a"}}',
  b'{"contentBlockIndex":1,"contentBlockIndex":0,"delta":{"text":"a"}}']:
  add("delta-duplicates-"+str(len(out)),endbad([start(),e("contentBlockDelta",payload),close(0),stop()]))
 add("duplicate-tool-start-keys",[start(),e("contentBlockStart",b'{"contentBlockIndex":0,"start":{"toolUse":null,"toolUse":{"toolUseId":"I","name":"N"}}}'),close(0),stop("tool_use"),finish()])

 for index in [-1,1.0,1<<64,1024,0x100000000,None,"0",False]:
  add("index-"+str(index),endbad([start(),e("contentBlockDelta",{"contentBlockIndex":index,"delta":{"text":"x"}})]))
 for payload in [b'{"contentBlockIndex":-0,"delta":{"text":"x"}}',b'{"contentBlockIndex":0e0,"delta":{"text":"x"}}']:
  add("index-token-"+str(len(out)),endbad([start(),e("contentBlockDelta",payload)]))
 for typ,payload in [
  ("messageStart",{}),("messageStart",{"role":"user"}),("messageStart",{"role":None}),
  ("contentBlockStart",{"contentBlockIndex":0}),("contentBlockStart",{"contentBlockIndex":0,"start":None}),
  ("contentBlockStart",{"contentBlockIndex":0,"start":{"x":{}}}),("contentBlockStart",{"contentBlockIndex":0,"start":{"toolUse":None}}),
  ("contentBlockStart",{"contentBlockIndex":0,"start":{"toolUse":{"toolUseId":"id"}}}),
  ("contentBlockDelta",{"contentBlockIndex":0}),("contentBlockDelta",{"contentBlockIndex":0,"delta":{}}),
  ("contentBlockDelta",{"contentBlockIndex":0,"delta":{"text":False}}),
  ("contentBlockDelta",{"contentBlockIndex":0,"delta":{"toolUse":None}}),
  ("contentBlockDelta",{"contentBlockIndex":0,"delta":{"reasoningContent":None}}),
  ("contentBlockDelta",{"contentBlockIndex":0,"delta":{"reasoningContent":{}}}),
  ("contentBlockDelta",{"contentBlockIndex":0,"delta":{"reasoningContent":{"redactedContent":False}}}),
  ("contentBlockDelta",{"contentBlockIndex":0,"delta":{"reasoningContent":{"foo":"x"}}}),
  ("contentBlockDelta",{"contentBlockIndex":0,"delta":{"reasoningContent":{"text":"x","signature":"y"}}}),
  ("messageStop",{}),("messageStop",{"stopReason":0}),("contentBlockStop",{"contentBlockIndex":0})]:
  add("bad-payload-"+str(len(out)),endbad([start(),e(typ,payload)]))
 for bad in [start(),e("contentBlockStart",{"contentBlockIndex":0,"start":{}}),delta(0,"x"),close(0),stop()]:
  add("before-start-"+str(len(out)),endbad([bad]))
 for seq in [
  [start(),start()],[start(),delta(0,"x"),stop()],[start(),delta(1,"x"),close(1),stop()],
  [start(),e("contentBlockStart",{"contentBlockIndex":0,"start":{}}),close(0)],
  [start(),delta(0,"x"),close(0),delta(0,"x")],[start(),delta(0,"x"),close(0),close(0)],
  [start(),delta(0,"x"),tool(0)],[start(),stop(),delta(0,"x")],[start(),stop(),stop()],
  [start(),tool(0),tool(1)],[start(),tool(0),close(0),tool(1)],
  [start(),reasoning(0,"redactedContent",""),close(0)],
  [start(),reasoning(0,"signature","sig"),reasoning(0,"text","x")],
  [start(),delta(0,"x"),reasoning(0,"text","y")],
  [start(),tool(0),delta(0,"x")],[start(),delta(0,"x"),tool_input(0,"y")],
  [start(),delta(0,"x"),reasoning(0,"redactedContent","eQ==")],
  [start(),reasoning(0,"signature","s"),delta(0,"x")]]:
  add("sequence-"+str(len(out)),endbad(seq))
 for b64 in ["=","AA=","AA","AAA","AAAA=","A===","AB==","AAB=","AA== ","AA==\n","-_==","é","====","A","", "AA==","AAA=","AAAA"]:
  add("base64-"+str(len(out)),endbad([start(),reasoning(0,"redactedContent",b64),close(0),stop()]))
 chars=list(range(161))+[0x1680,*range(0x2000,0x200c),0x2028,0x2029,0x202f,0x205f,0x3000,0xfeff,0x1f600]
 for char in chars:
  identity="a"+chr(char)+"b"
  add("identity-"+hex(char),endbad([start(),tool(0,identity,"N"),close(0),stop("tool_use")]))
 for identity in ["","a"*256,"a"*257,"é"*128,"é"*129]:
  for field in ["id","name"]:
   add("identity-size-"+field+str(len(out)),endbad([start(),tool(0,identity if field=="id" else "I",identity if field=="name" else "N"),close(0),stop("tool_use")]))

 for limit in [0,1,2,3,4,7]:
  add("text-limit-"+str(limit),endbad([start(),delta(0,"é"),delta(0,"x"),close(0),stop()]),limit)
  add("tool-limit-"+str(limit),endbad([start(),tool(0,"I","N"),tool_input(0,"{}"),close(0),stop("tool_use")]),limit)
  add("redacted-limit-"+str(limit),endbad([start(),reasoning(0,"redactedContent","AAEC"),close(0),stop()]),limit)
 add("charge-before-text-type",endbad([start(),tool(0,"I","N"),delta(0,"xxxx")]),2)
 add("charge-before-tool-type",endbad([start(),delta(0,""),tool_input(0,"xxx")]),0)
 add("charge-before-redacted-type",endbad([start(),delta(0,""),reasoning(0,"redactedContent","AA==")]),0)
 add("reasoning-type-before-charge",endbad([start(),delta(0,""),reasoning(0,"text","xxx")]),0)
 add("signature-lock-before-charge",endbad([start(),reasoning(0,"signature","s"),reasoning(0,"text","xxx")]),1)
 for kind in ["unknown","","ContentBlockDelta"]:
  for payload in [{},[],False,1,b"null",b'{"n":1e309}',b'{"n":1e-400}',b'{"s":"\\ud800"}',b'{"s":"\\ud83d\\ude00"}']:
   add("unknown-"+str(len(out)),endbad([e(kind,payload)]))
 for msg in ["exception","error"]:
  for exception in ["validationException","throttlingException","serviceUnavailableException","modelStreamErrorException","internalServerException","",None,"other"]:
   hs=[(":message-type",7,msg.encode()),(":error-code",7,b"throttlingException")]
   if exception is not None:hs.append((":exception-type",7,exception.encode()))
   add("provider-"+str(len(out)),endbad([e("ignored",b"\xffbad",hs)]))
 hs=[(":message-type",7,b"exception"),(":exception-type",6,b"validationException"),(":error-code",7,b"internalServerException")]
 add("provider-nonstring-fallback",endbad([e("ignored",b"",hs)]))
 default=[(":message-type",7,b"event"),(":content-type",7,b"application/json"),(":event-type",7,b"messageStart")]
 for i in range(3):
  for mode in ["absent","wrong","binary"]:
   hs=default.copy()
   if mode=="absent":del hs[i]
   else:hs[i]=(hs[i][0],6 if mode=="binary" else 7,b"bad")
   add("headers-"+str(len(out)),endbad([e("",{"role":"assistant"},hs)]))
 add("duplicate-header",endbad([e("",{},default+[default[0]])]))
 for payload in [b"",b"{}",b" \t\r\n{}",b"\xff",b'{"role":"assistant"}x',b'{"role":"assistant","x":[1,]}',
  b'{"role":"assistant","x":'+b"["*128+b"0"+b"]"*128+b"}"]:
  add("envelope-json-"+str(len(out)),endbad([e("messageStart",payload)]))
 good=wire("messageStart",{"role":"assistant"})
 for i in [0,4,8,11,12,len(good)//2,len(good)-1]:
  damaged=bytearray(good);damaged[i]^=1;add("crc-"+str(i),endbad([{"wire_hex":damaged.hex()}]))
 for size in [0,1,11,12,15,len(good)-1,len(good),len(good)+1,(1<<64)-1]:
  add("event-limit-"+str(size),endbad([start()]),max_event=size)
 for nbytes in [0,1,12,15,16]:
  add("short-wire-"+str(nbytes),endbad([{"wire_hex":("00"*nbytes)}]))
 rng=random.Random(0x4245445354524541)
 for case in range(64):
  count=rng.randrange(1,9);actions=[start()];seen=set()
  for _ in range(rng.randrange(count,4*count+1)):
   i=rng.randrange(count);part=rng.choice(["a","é","中","😀",""]);seen.add(i);actions.append(delta(i,part))
  for i in range(count):
   if i not in seen:actions.append(delta(i,""))
  order=list(range(count));rng.shuffle(order);actions += [close(i) for i in order]+[stop(),finish()]
  add("seeded-interleave-"+str(case),actions)
 actions=[start()]
 for i in reversed(range(1024)):actions.append(delta(i,""))
 for i in reversed(range(1024)):actions.append(close(i))
 actions += [stop(),finish()]
 add("all-1024-indices",actions,0)
 part="a"*(MAX//2)
 add("full-retained",[start(),delta(0,part),delta(0,part),close(0),stop(),finish()])
 add("signature-full-and-over",endbad([start(),reasoning(0,"signature",part),reasoning(0,"signature",part),reasoning(0,"signature","x")]),(1<<64)-1)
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

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True)
 p.add_argument("--cargo",required=True);p.add_argument("--rustc",required=True);p.add_argument("--target-cache",type=Path)
 p.add_argument("--fixture",type=Path,default=HERE/"data/bedrock_stream_original.json.gz")
 a=p.parse_args();output=a.output.resolve()
 if output.exists():p.error("--output must be new")
 bridge=HERE/"bedrock_stream_oracle.rs";lock=ROOT/"rust/Cargo.lock"
 snapshot=source_snapshot();bridgehash=digest(bridge)
 pins={(x["name"],x["version"]):x for x in tomllib.loads(lock.read_text())["package"]}
 serde_versions=[v for n,v in pins if n=="serde_json"]
 if len(serde_versions)!=1:raise ValueError("ambiguous original serde_json pin")
 output.mkdir(parents=True);(output/"src").mkdir()
 shutil.copyfile(bridge,output/"src/main.rs");shutil.copyfile(lock,output/"Cargo.lock")
 manifest='[package]\nname="bedrock-stream-oracle"\nversion="0.0.0"\nedition="2021"\n[dependencies]\n'
 for name in ["pipecat-aws-bedrock","pipecat-services"]:
  manifest+=name+"={path="+json.dumps(str(ROOT/"rust/crates"/name))+"}\n"
 manifest+='serde_json="='+serde_versions[0]+'"\n'
 (output/"Cargo.toml").write_text(manifest)
 if a.target_cache:shutil.copytree(a.target_cache,output/"target",copy_function=shutil.copy2)
 cargo,rustc=str(Path(a.cargo).resolve()),str(Path(a.rustc).resolve())
 env=dict(os.environ,RUSTC=rustc,CARGO_TARGET_DIR=str(output/"target"))
 command=[cargo,"build","--release","--offline"]
 result=subprocess.run(command,cwd=output,env=env,capture_output=True,text=True,timeout=600)
 if result.returncode:raise RuntimeError(result.stderr or result.stdout)
 dependencies=[]
 for x in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
  if x["name"]=="bedrock-stream-oracle":continue
  pin=pins.get((x["name"],x["version"]))
  if pin is None or any(x.get(k)!=pin.get(k) for k in ["source","checksum"]):raise ValueError("dependency drift: "+repr(x))
  dependencies.append(x)
 if source_snapshot()!=snapshot or digest(bridge)!=bridgehash:raise ValueError("original sources changed during oracle build")
 artifact=output/"target/release/bedrock-stream-oracle";data=cases()
 transcript="\n".join(input_line(c) for c in data)+"\n"
 result=subprocess.run([str(artifact)],input=transcript,capture_output=True,text=True,check=True,timeout=180)
 lines=result.stdout.splitlines()
 if len(lines)!=len(data):raise ValueError("oracle output count differs")
 for c,line in zip(data,lines):
  c["original"]=json.loads(line)
  if len(c["original"]["results"])!=len(c["actions"]):raise ValueError("oracle action count differs")
 receipt=dict(schema="pipecat.hia.bedrock-stream-oracle-build.v1",test_only=True,
  sources=snapshot,original_protocol_sha256=digest(PROTOCOL),original_lock_sha256=digest(lock),
  bridge_sha256=bridgehash,artifact_sha256=digest(artifact),dependencies=dependencies,command=command,
  rustc=subprocess.check_output([rustc,"--version"],text=True).strip(),
  cargo=subprocess.check_output([cargo,"--version"],text=True).strip(),
  input_sha256=hashlib.sha256(transcript.encode()).hexdigest(),output_sha256=hashlib.sha256(result.stdout.encode()).hexdigest(),
  cases=len(data),actions=sum(len(c["actions"]) for c in data))
 (output/"bedrock-stream-oracle.build.json").write_text(json.dumps(receipt,indent=2)+"\n")
 a.fixture.parent.mkdir(parents=True,exist_ok=True)
 payload=(json.dumps(dict(schema="pipecat.hia.bedrock-stream-original.v1",receipt=receipt,cases=data,original_output=result.stdout),separators=(",",":"),ensure_ascii=False)+"\n").encode("utf-8")
 if a.fixture.suffix!=".gz":raise ValueError("--fixture must end in .gz")
 compressed=io.BytesIO()
 with gzip.GzipFile(filename="",mode="wb",fileobj=compressed,mtime=0) as archive:archive.write(payload)
 a.fixture.write_bytes(compressed.getvalue())
 print(json.dumps(dict(status="PASS",cases=len(data),actions=receipt["actions"],fixture=str(a.fixture),
  raw_bytes=len(payload),raw_sha256=hashlib.sha256(payload).hexdigest(),compressed_bytes=len(compressed.getvalue()),
  original_protocol_sha256=digest(PROTOCOL),artifact_sha256=digest(artifact))))
if __name__=="__main__":main()
