#!/usr/bin/env python3
"""Build and execute the full unchanged original AWS auth.rs for endpoint admission fixtures."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import tomllib

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
PROVIDERS={
 1:ROOT/"rust/crates/pipecat-aws-speech/src/polly.rs",
 2:ROOT/"rust/crates/pipecat-aws-speech/src/transcribe.rs",
 3:ROOT/"rust/crates/pipecat-aws-bedrock/src/client.rs",
}
PATHS={1:"/v1/speech",2:"/stream-transcription-websocket",3:"/"}
PREFIX={1:"https://polly.",2:"wss://transcribestreaming.",3:"https://bedrock-runtime."}
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def regional_source():
 segments=[];arms=[]
 for provider,path in PROVIDERS.items():
  raw=path.read_text();start=raw.index("endpoint: format!(")+len("endpoint: ")
  pos=start+len("format!");depth=0;quoted=False;escaped=False;stop=None
  for i in range(pos,len(raw)):
   ch=raw[i]
   if quoted:
    if escaped:escaped=False
    elif ch=="\\":escaped=True
    elif ch=='"':quoted=False
   elif ch=='"':quoted=True
   elif ch=="(":depth+=1
   elif ch==")":
    depth-=1
    if depth==0:stop=i+1;break
  if stop is None:raise ValueError("unclosed original endpoint format")
  expr=raw[start:stop];arms.append(f"{provider} => {expr},")
  segments.append(dict(provider=provider,path=str(path.relative_to(ROOT)),source_sha256=digest(path),
   start=len(raw[:start].encode()),end=len(raw[:stop].encode()),sha256=hashlib.sha256(expr.encode()).hexdigest()))
 source="use crate::original as auth;\npub fn endpoint(region:&str,provider:u32)->String {\n let region=region.to_owned();\n match provider {\n"+"\n".join(arms)+'\n _=>panic!("provider")\n }\n}\n'
 return source,segments
def expected(region,provider):
 return PREFIX[provider]+region+(".amazonaws.com.cn" if region.startswith("cn-") else ".amazonaws.com")+(":8443" if provider==2 else "")+PATHS[provider]
def cases():
 result=[]
 def add(kind,**kw):result.append(dict(kind=kind,**kw))
 regions=["us-east-1","cn-north-1","a","0","a"*63,"cn-x","cnx","","-x","x-","UPPER","x_y","a"*64]
 for provider in (1,2,3):
  for region in regions:add("R",provider=provider,region=region)
  for region in ["us-east-1","cn-north-1"]:
   ex=expected(region,provider);path=PATHS[provider]
   for label,value in [("exact",ex),("query-empty",ex+"?"),("fragment-empty",ex+"#"),
       ("query",ex+"?a=1"),("fragment",ex+"#f"),("raw-case",ex.upper().replace(path.upper(),path)),
       ("wrong-path",ex[:-len(path)]+"/other"),("missing-slash",ex.rstrip("/"))]:
    add("P",provider=provider,region=region,value=value,label=label)
   for scheme in ["http","https","ws","wss","ftp"]:
    for host in ["127.0.0.1","127.255.255.255","localhost","[::1]","[0:0:0:0:0:0:0:1]",
                 "[::ffff:127.0.0.1]","2130706433","0x7f000001","127.1","127.0.0.1.","example.com"]:
     add("P",provider=provider,region=region,value=f"{scheme}://{host}:8443{path}",label="scheme-host")
   for authority in ["u@127.0.0.1","u:p@127.0.0.1",":p@127.0.0.1","@127.0.0.1",
                     "127.0.0.1:0","127.0.0.1:65535"]:
    add("P",provider=provider,region=region,value=f"http://{authority}{path}",label="userinfo-port")
   for value in [f" \thttp://127.0.0.1{path}\n",f"http://127.0.0.1/a/..{path}",
                 f"https://[::0.0.0.1]{path}",f"http://127.0.0.1{path}?"]:
    add("P",provider=provider,region=region,value=value,label="parser-normalization")
  for region in ["","-a","A","x_y"]:
   add("P",provider=provider,region=region,value="http://127.0.0.1"+PATHS[provider],label="invalid-region")
 for ws in (False,True):
  for raw,path in [
   ("http://127.0.0.1/x","/x"),("https://example.com/x","/x"),("ftp://example.com/x","/x"),
   ("file:///x","/x"),("mailto:dummy@example.com","dummy@example.com"),
   ("https://example.com/x?","/x"),("https://example.com/x#","/x"),
   ("https://u:p@example.com/x","/x"),("https://@example.com/x","/x"),
   ("wss://[::1]/x","/x"),("https://example.com/a/../x","/x"),
   ("https://bücher.example/空","/%E7%A9%BA"),("not a URL","/x"),
   ("https://[::1","/x"),("https://example.com:65536/x","/x")]:
   for same in (True,False):
    add("E",value=raw,expected=raw if same else "https://different.example/x",path=path,websocket=ws)
 for port in [0,1,9,10,80,99,100,443,999,1000,8443,9999,10000,65534,65535]:
  for host in ["example.com","[::1]"]:
   raw=f"https://{host}:{port}/x";add("E",value=raw,expected=raw,path="/x",websocket=False)
 rng=random.Random(0x415753454E44)
 ips=["","localhost","127.0.0.1","127.255.255.255","126.255.255.255","128.0.0.0","0.0.0.0",
      "127.0.0.01","127.00.0.1","127.0.0.1.","127.0.0","127.1","2130706433","0x7f000001",
      "::1","0:0:0:0:0:0:0:1","::","1::","::2","::ffff:127.0.0.1","::0.0.0.1",
      "[::1]","[[::1]]","][127.0.0.1][","[127.0.0.1]","[::1]:80","::1%lo"," ::1",
      "0:0:0:0:0:0:0:01","0:0:0:0:0:0:0:00001",":::1","::0::1","秘密","127.0.0.1\0"]
 for first in range(256):
  ips.append(f"{first}.{rng.randrange(256)}.{rng.randrange(256)}.{rng.randrange(256)}")
  ips.append(f"127.{first}.{rng.randrange(256)}.{rng.randrange(256)}")
 for width in range(1,5):
  zero="0"*width;one="0"*(width-1)+"1"
  ips.append(":".join([zero]*7+[one]))
  for pre in range(8):
   for post in range(8):
    ips.append(":".join([zero]*pre)+"::"+":".join([zero]*post+[one]))
 for width in [1,4]:
  zero="0"*width
  for pre in range(7):
   for post in range(7):
    ips.append(":".join([zero]*pre)+"::"+":".join([zero]*post+["0.0.0.1"]))
 for _ in range(128):
  ips.append(":".join(["0"*rng.randrange(1,5) for _ in range(7)]+["0"*rng.randrange(4)+"1"]))
 for _ in range(512):
  ips.append("".join(rng.choice("0123456789abcdefABCDEF:.[]x% \0") for _ in range(rng.randrange(1,48))))
 for value in ips:add("I",value=value)
 return result
def input_line(c):
 def hx(x):return x.encode().hex()
 if c["kind"]=="I":return "I\t"+hx(c["value"])
 if c["kind"]=="R":return "\t".join(["R",str(c["provider"]),hx(c["region"])])
 if c["kind"]=="P":return "\t".join(["P",str(c["provider"]),hx(c["region"]),hx(c["value"])])
 return "\t".join(["E",hx(c["value"]),hx(c["expected"]),hx(c["path"]),str(int(c["websocket"]))])
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True)
    p.add_argument("--cargo",default=shutil.which("cargo"));p.add_argument("--rustc",default=shutil.which("rustc"))
    p.add_argument("--fixture",type=Path,default=HERE/"data/aws_endpoint_original.json")
    a=p.parse_args()
    if not a.cargo or not a.rustc:p.error("--cargo and --rustc required")
    output=a.output.resolve()
    if output.exists():p.error("--output must be new")
    source=ROOT/"rust/crates/pipecat-aws-common/src/auth.rs";source_lock=ROOT/"rust/Cargo.lock";bridge=HERE/"aws_endpoint_oracle.rs"
    extracted,segments=regional_source()
    before={str(x):digest(x) for x in (source,source_lock,bridge,*PROVIDERS.values())}
    original={(x["name"],x["version"]):x for x in tomllib.loads(source_lock.read_text())["package"] if "checksum" in x}
    output.mkdir(parents=True);(output/"src").mkdir()
    shutil.copyfile(source,output/"src/original_auth.rs");shutil.copyfile(bridge,output/"src/main.rs");shutil.copyfile(source_lock,output/"Cargo.lock")
    (output/"src/regional.rs").write_text(extracted)
    (output/"Cargo.toml").write_text('[package]\nname="aws-endpoint-oracle"\nversion="0.0.0"\nedition="2021"\n'
        '[dependencies]\nchrono={version="=0.4.45",default-features=false,features=["clock"]}\n'
        'hmac="=0.12.1"\nsha2="=0.10.9"\nurl="=2.5.8"\nreqwest={version="=0.12.28",default-features=false}\n')
    cargo,rustc=str(Path(a.cargo).resolve()),str(Path(a.rustc).resolve())
    command=[cargo,"build","--release","--offline"]
    env=dict(os.environ,RUSTC=rustc,CARGO_TARGET_DIR=str(output/"target"))
    r=subprocess.run(command,cwd=output,env=env,capture_output=True,text=True,timeout=360)
    if r.returncode:raise RuntimeError(r.stderr or r.stdout)
    dependencies=[]
    for x in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
        if x["name"]=="aws-endpoint-oracle":continue
        pin=original.get((x["name"],x["version"]))
        if pin is None or any(x.get(k)!=pin.get(k) for k in ("source","checksum")):
            raise ValueError("oracle dependency differs from original Cargo.lock: "+repr(x))
        dependencies.append(x)
    if before!={str(x):digest(x) for x in (source,source_lock,bridge,*PROVIDERS.values())}:raise ValueError("oracle sources changed during build")
    artifact=output/"target/release/aws-endpoint-oracle";data=cases()
    inp="\n".join(input_line(c) for c in data)+"\n"
    r=subprocess.run([str(artifact)],input=inp,capture_output=True,text=True,timeout=90,check=True)
    lines=r.stdout.splitlines()
    if len(lines)!=len(data):raise ValueError("oracle output count differs")
    for c,line in zip(data,lines):
        cols=line.split("\t")
        if cols[0]=="I":
            c["original"]=dict(loopback=cols[1]=="1")
        elif cols[0]=="R":
            c["original"]=dict(code=int(cols[1]),endpoint_hex=cols[2],required_path_hex=cols[3],websocket=cols[4]=="1")
        else:
            if cols[0]!="A" or len(cols)!=14:raise ValueError(line)
            c["original"]=dict(code=int(cols[1]),parsed=cols[2]=="1",scheme_hex=cols[3],
                host_hex=cols[4],path_hex=cols[5],flags=int(cols[6]),port=int(cols[7]),
                port_present=int(cols[8]),formatted_host_hex=cols[9],serialized_hex=cols[10],
                expected_hex=cols[11],required_path_hex=cols[12],websocket=cols[13]=="1")
    receipt=dict(schema="pipecat.hia.aws-endpoint-oracle-build.v1",test_only=True,
        original_auth_sha256=digest(source),original_lock_sha256=digest(source_lock),
        bridge_sha256=digest(bridge),artifact_sha256=digest(artifact),dependencies=dependencies,
        regional_statements=segments,regional_source_sha256=digest(output/"src/regional.rs"),command=command,rustc=subprocess.check_output([rustc,"--version"],text=True).strip(),
        cargo=subprocess.check_output([cargo,"--version"],text=True).strip(),
        input_sha256=hashlib.sha256(inp.encode()).hexdigest(),
        output_sha256=hashlib.sha256(r.stdout.encode()).hexdigest(),cases=len(data))
    (output/"aws-endpoint-oracle.build.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    a.fixture.parent.mkdir(parents=True,exist_ok=True)
    a.fixture.write_text(json.dumps(dict(schema="pipecat.hia.aws-endpoint-original.v1",receipt=receipt,cases=data),indent=2,ensure_ascii=False)+"\n")
    print(json.dumps(dict(status="PASS",cases=len(data),admissions=sum(c["kind"] in ("E","P") and c["original"]["parsed"] for c in data),loopback_cases=sum(c["kind"]=="I" for c in data),
                         fixture=str(a.fixture),source_sha256=digest(source),artifact_sha256=digest(artifact))))
if __name__=="__main__":main()
