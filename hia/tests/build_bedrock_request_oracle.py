#!/usr/bin/env python3
"""Compile the complete unchanged original Bedrock crate and capture real requests."""
from __future__ import annotations
import argparse
import hashlib
import gzip
import io
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import tomllib
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
CLIENT=ROOT/"rust/crates/pipecat-aws-bedrock/src/client.rs"
DEFAULT_LIMITS=[24<<20,4<<20,64<<20,8<<20,16]
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def route_source():
 raw=CLIENT.read_bytes();start=raw.index(b"    fn route(");body=raw.index(b"{",start)
 depth=0;quoted=False;escaped=False;end=None
 for i in range(body,len(raw)):
  b=raw[i]
  if quoted:
   if escaped:escaped=False
   elif b==92:escaped=True
   elif b==34:quoted=False
   continue
  if b==34:quoted=True
  elif b==123:depth+=1
  elif b==125:
   depth-=1
   if depth==0:end=i+1;break
 if end is None:raise ValueError("unbalanced route source")
 span=raw[start:end]
 source=("use pipecat_aws_common::auth;\nuse pipecat_aws_bedrock::ServiceError;\n"
  "fn invalid(s:&str)->ServiceError {ServiceError::InvalidRequest(s.into())}\n"
  "struct Probe { origin:url::Url }\nimpl Probe {\n"+span.decode()+"\n}\n"
  "pub fn probe(origin:url::Url,model:&str,streaming:bool)->Result<(url::Url,String),ServiceError>{Probe{origin}.route(model,streaming)}\n")
 receipt=dict(path=str(CLIENT.relative_to(ROOT)),source_sha256=digest(CLIENT),start=start,end=end,sha256=hashlib.sha256(span).hexdigest())
 return source,receipt
def input_line(c):
 return json.dumps({k:v for k,v in c.items() if k!="original"},ensure_ascii=False,separators=(",",":"),sort_keys=True)
def base():
 return dict(kind="request",label="base",access="AKIDEXAMPLE",secret="wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",token=None,
  region="us-east-1",endpoint="https://bedrock-runtime.us-east-1.amazonaws.com/",streaming=True,time="20241010T010203Z",
  limits=DEFAULT_LIMITS.copy(),timeout_flags=7,retry=0,
  request={"model":"us.amazon.nova-lite-v1:0","context":{"messages":[{"role":"user","content":"Hello Bedrock"}]}})
def cases():
 out=[]
 def add(label,**kw):
  c=json.loads(json.dumps(base()));c.update(kw);c["label"]=label;out.append(c);return c
 models=["us.amazon.nova-lite-v1:0","anthropic.claude-3-5-sonnet-20241022-v2:0",
  "arn:aws:bedrock:us-east-1:123456789012:inference-profile/us.amazon.nova-lite-v1:0",
  "arn:aws-cn:bedrock:cn-north-1:123456789012:custom-model/name/value","a/b/c","/a","a/","a//b",
  "...",".hidden","abc..","-._:/a",":/"*1024,"a"*2048]
 for stream in (False,True):
  for i,model in enumerate(models):
   c=add(f"model-{stream}-{i}",streaming=stream);c["request"]["model"]=model
 for region in ["us-east-1","cn-north-1","cn-","a","a-0","x"*63]:
  domain="amazonaws.com.cn" if region.startswith("cn-") else "amazonaws.com"
  for stream in (False,True):
   add("regional-"+region+str(stream),region=region,endpoint=f"https://bedrock-runtime.{region}.{domain}/",streaming=stream,token="TOKEN/+=")
 for scheme in ["http","https","ws","wss","ftp"]:
  for host in ["127.0.0.1","127.254.0.99","[::1]","[0:0:0:0:0:0:0:1]","[::ffff:127.0.0.1]","localhost","example.com"]:
   for port in ["",":0",":443",":8443"]:
    add("endpoint-combination",endpoint=f"{scheme}://{host}{port}/")
 for suffix in ["/","/?","/#","/x","/a/../","//","/%2E/"]:
  add("path-policy",endpoint="http://127.0.0.1:8123"+suffix)
 for endpoint in [
  "https://BEDROCK-RUNTIME.us-east-1.amazonaws.com/","https://bedrock-runtime.us-east-1.amazonaws.com:443/",
  "https://bedrock-runtime.us-east-1.amazonaws.com","HTTPS://bedrock-runtime.us-east-1.amazonaws.com/",
  "http://2130706433/","http://0x7f000001/","http://127.1/","http://0177.0.0.1/",
  "http://@127.0.0.1/","http://u@127.0.0.1/","http://:p@127.0.0.1/",
  "http://127.0.0.1/a/../","http://127.0.0.1:65535/","http://[::1]:0/",
  "not a URL","http://[::1","http://127.0.0.1:65536/"]:
  add("endpoint-special",endpoint=endpoint)
 for i,value in enumerate(["20240101T000000Z","00000101T000060Z","20240229T123460Z","99991231T235959Z","20240230T000000Z","","20240101T250000Z"]):
  add("time-"+str(i),time=value,token="ST+//==")
 for key,values in [("access",["","A"*257,"BAD-KEY"]),("secret",["","s"*4097,"x y"]),("token",["","t"*16385,"t\nt"])]:
  for value in values:add("credential-"+key,**{key:value})
 add("max-credentials",access="A"*256,secret="s"*4096,token="t"*16384)
 for index,values in enumerate([[0,1,64<<20,(64<<20)+1,(1<<64)-1],
  [0,15,16,16<<20,(16<<20)+1,(1<<64)-1],
  [0,1,256<<20,(256<<20)+1,(1<<64)-1],
  [0,1,8<<20,(8<<20)+1,(1<<64)-1],
  [0,1,32,33,1024,1025,(1<<64)-1]]):
  for value in values:
   c=add(f"limits-{index}-{value}");c["limits"][index]=value
 for flags in range(16):
  for retry in [0,1]:add(f"timeouts-{flags}-{retry}",timeout_flags=flags,retry=retry)
 for region in ["","US-EAST-1","-x","x-","x_y","中","r"*64]:
  add("invalid-region",region=region,endpoint="http://127.0.0.1/")
 # Multiple invalid inputs bind the original constructor/config/signing order.
 add("order-credentials-region",access="",region="",endpoint="http://127.0.0.1/x")
 c=add("order-region-limits",region="");c["limits"][0]=0
 c=add("order-limits-endpoint",endpoint="http://localhost/");c["limits"][4]=0
 add("order-endpoint-time",endpoint="http://localhost/",time="")
 c=add("order-body-time",time="");c["limits"][0]=1
 c=add("order-model-time",time="");c["request"]["model"]=".."
 invalid_models=["",".","..","a/./b","a/../b","a b","a%2Fb","a?b","a#b","模型","a\0b","a\nb","x"*2049]
 for model in invalid_models:
  c=add("invalid-model");c["request"]["model"]=model
 rng=random.Random(0x424544524F434B)
 alphabet="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-._:/"
 for i in range(96):
  c=add(f"seeded-{i}",streaming=bool(i&1),token=None if i%3 else "T+/"+str(i))
  while True:
   model="".join(rng.choice(alphabet) for _ in range(rng.randrange(1,160)))
   if all(p not in (".","..") for p in model.split("/")):break
  c["request"]["model"]=model
  c["request"]["context"]["messages"][0]["content"]="".join(rng.choice("abc é中\n\t") for _ in range(rng.randrange(0,200)))
  c["endpoint"]=rng.choice(["http://127.0.0.1:8123/","https://[::1]:8443/","https://bedrock-runtime.us-east-1.amazonaws.com/"])
 # Prepared body is exactly 1 MiB; input request serialization is under the
 # original default 24 MiB limit. The string uses only one-byte unescaped text.
 c=add("full-body");c["request"]["context"]["messages"][0]["content"]="a"*((1<<20)-98)
 # Original adapter body overhead for this simple message is derived below
 # in the builder from the actual oracle output, never from production code.
 route_models=models+invalid_models+["a"+chr(i)+"b" for i in range(128)]+["//","a///b",".../...","a/..x/b"]
 for streaming in [False,True]:
  for model in route_models:
   out.append(dict(kind="route",origin="http://[::1]:8123/",model=model,streaming=streaming))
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
 p.add_argument("--cargo",required=True);p.add_argument("--rustc",required=True)
 p.add_argument("--fixture",type=Path,default=HERE/"data/bedrock_request_original.json.gz")
 a=p.parse_args();output=a.output.resolve()
 if output.exists():p.error("--output must be new")
 bridge=HERE/"bedrock_request_oracle.rs";lock=ROOT/"rust/Cargo.lock"
 source,span=route_source();snapshot=source_snapshot();bridgehash=digest(bridge)
 pins={(x["name"],x["version"]):x for x in tomllib.loads(lock.read_text())["package"]}
 serde_versions=[v for n,v in pins if n=="serde_json"]
 if len(serde_versions)!=1:raise ValueError("ambiguous original serde_json pin")
 output.mkdir(parents=True);(output/"src").mkdir()
 shutil.copyfile(bridge,output/"src/main.rs");shutil.copyfile(lock,output/"Cargo.lock")
 (output/"src/route_probe.rs").write_text(source)
 manifest='[package]\nname="bedrock-request-oracle"\nversion="0.0.0"\nedition="2021"\n[dependencies]\n'
 for name in ["pipecat-aws-bedrock","pipecat-aws-common","pipecat-services"]:
  manifest+=name+"={path="+json.dumps(str(ROOT/"rust/crates"/name))+"}\n"
 manifest+='serde_json="='+serde_versions[0]+'"\nurl="=2.5.8"\n'
 (output/"Cargo.toml").write_text(manifest)
 cargo,rustc=str(Path(a.cargo).resolve()),str(Path(a.rustc).resolve())
 env=dict(os.environ,RUSTC=rustc,CARGO_TARGET_DIR=str(output/"target"))
 command=[cargo,"build","--release","--offline"]
 result=subprocess.run(command,cwd=output,env=env,capture_output=True,text=True,timeout=600)
 if result.returncode:raise RuntimeError(result.stderr or result.stdout)
 dependencies=[]
 for x in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
  if x["name"]=="bedrock-request-oracle":continue
  pin=pins.get((x["name"],x["version"]))
  if pin is None or any(x.get(k)!=pin.get(k) for k in ["source","checksum"]):raise ValueError("dependency drift: "+repr(x))
  dependencies.append(x)
 if source_snapshot()!=snapshot or digest(bridge)!=bridgehash:raise ValueError("original sources changed during oracle build")
 artifact=output/"target/release/bedrock-request-oracle";data=cases()
 # Qualify the exact full-extent prepared body by consulting the complete
 # original adapter, then execute the final transcript once.
 full=next(x for x in data if x.get("label")=="full-body")
 probe=subprocess.run([str(artifact)],input=input_line(full)+"\n",capture_output=True,text=True,check=True,timeout=120)
 observation=json.loads(probe.stdout)
 actual=len(bytes.fromhex(observation["prepared"]["body_hex"]))
 text=full["request"]["context"]["messages"][0]["content"]
 full["request"]["context"]["messages"][0]["content"]=text+"a"*((1<<20)-actual) if actual<=(1<<20) else text[:len(text)-actual+(1<<20)]
 transcript="\n".join(input_line(c) for c in data)+"\n"
 result=subprocess.run([str(artifact)],input=transcript,capture_output=True,text=True,check=True,timeout=180)
 lines=result.stdout.splitlines()
 if len(lines)!=len(data):raise ValueError("oracle output count differs")
 for c,line in zip(data,lines):c["original"]=json.loads(line)
 full=next(c for c in data if c.get("label")=="full-body")
 if not full["original"]["ok"] or len(bytes.fromhex(full["original"]["body_hex"]))!=(1<<20):raise ValueError("full body qualification failed")
 receipt=dict(schema="pipecat.hia.bedrock-request-oracle-build.v1",test_only=True,
  sources=snapshot,original_client_sha256=digest(CLIENT),original_lock_sha256=digest(lock),
  bridge_sha256=bridgehash,route_span=span,route_source_sha256=digest(output/"src/route_probe.rs"),
  artifact_sha256=digest(artifact),dependencies=dependencies,command=command,
  rustc=subprocess.check_output([rustc,"--version"],text=True).strip(),
  cargo=subprocess.check_output([cargo,"--version"],text=True).strip(),
  input_sha256=hashlib.sha256(transcript.encode()).hexdigest(),output_sha256=hashlib.sha256(result.stdout.encode()).hexdigest(),
  cases=len(data))
 (output/"bedrock-request-oracle.build.json").write_text(json.dumps(receipt,indent=2)+"\n")
 a.fixture.parent.mkdir(parents=True,exist_ok=True)
 payload=(json.dumps(dict(schema="pipecat.hia.bedrock-request-original.v1",receipt=receipt,cases=data),indent=2,ensure_ascii=False)+"\n").encode("utf-8")
 if a.fixture.suffix!=".gz":raise ValueError("--fixture must end in .gz")
 compressed=io.BytesIO()
 with gzip.GzipFile(filename="",mode="wb",fileobj=compressed,mtime=0) as archive:archive.write(payload)
 a.fixture.write_bytes(compressed.getvalue())
 print(json.dumps(dict(status="PASS",cases=len(data),requests=sum(c["kind"]=="request" for c in data),
  routes=sum(c["kind"]=="route" for c in data),success=sum(c["original"].get("ok",False) for c in data),
  fixture=str(a.fixture),original_client_sha256=digest(CLIENT),artifact_sha256=digest(artifact))))
if __name__=="__main__":main()
