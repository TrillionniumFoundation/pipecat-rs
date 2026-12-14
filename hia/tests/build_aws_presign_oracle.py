#!/usr/bin/env python3
"""Build and execute the full unchanged original AWS auth.rs for presign fixtures."""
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
DEFAULT=dict(access="AKIDEXAMPLE",secret="wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
 token="TOKEN/+=",region="us-east-1",time="20241010T010203Z",
 url="wss://transcribestreaming.us-east-1.amazonaws.com:8443/stream-transcription-websocket",
 params=[["language-code","en-US"],["media-encoding","pcm"],["sample-rate","16000"]])
KEYS=["X-Amz-Algorithm","X-Amz-Credential","X-Amz-Date","X-Amz-Expires","X-Amz-SignedHeaders","X-Amz-Security-Token"]
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def cases():
 result=[]
 def add(label,**kw):
  c=dict(DEFAULT);c.update(kw);c["label"]=label;result.append(c)
 add("fixed-transcribe");add("no-session-token",token=None);add("empty-params",params=[])
 for n in [1,59,60,61,63,64,65,119,120,121,128,255,4095,4096]:
  add("secret-"+str(n),secret=("+/=-AZaz09"*500)[:n])
 for n in [1,63,64,65,1024,16384]:add("token-"+str(n),token=("TOKEN/+=.:%"*2000)[:n])
 for i,r in enumerate(["","-","A","a/b","a b","a=b","空/格","😀","\r\n","\0","a"*64,"a"*256]):
  add("unrestricted-region-"+str(i),region=r)
 for i,t in enumerate(["00000101T000000Z","00000229T010260Z","20000229T235960Z","20240101T000060Z","99991231T235959Z"]):
  add("chrono-valid-"+str(i),time=t)
 for i,u in enumerate(["wss://EXAMPLE.COM:443/","wss://example.com:8443/x","ws://127.0.0.1:80/x",
  "ws://127.0.0.1:9000/x","wss://[::1]:8443/x","wss://bücher.example/a/../空",
  "mailto:dummy@example.com","wss://example.com/x?old=1","wss://example.com/x#frag",
  "wss://example.com/x?old=1#frag","wss://user:pass@example.com/x"]):add("url-components-"+str(i),url=u)
 add("all-fixed-overwritten",params=[[k,"caller/+="] for k in KEYS])
 add("absent-token-keeps-caller-token",token=None,params=[["X-Amz-Security-Token","caller/+="]])
 add("signature-parameter-kept",params=[["X-Amz-Signature","caller=signature"]])
 add("case-sensitive-keys",params=[["x-amz-date","lower"],["X-AMZ-DATE","upper"],["X-Amz-Date","replace"]])
 add("empty-and-special-keys",params=[["",""],["!","=="],["空/格","😀=+=%3D"],["a&b","c?d#e\n"],["\0","x\t"]])
 for n in [0,1,31,55,56,63,64,65,127,128,255,256,1024,4096]:
  add("query-value-"+str(n),params=[["x","a"*n]])
 add("final-128-with-token",params=[[k,"old"] for k in KEYS]+[[f"q{i:03}","="] for i in range(122)])
 add("final-128-no-token",token=None,params=[[k,"old"] for k in KEYS[:5]]+[[f"q{i:03}","="] for i in range(123)])
 for label,kw in [
  ("access-empty",dict(access="")),("access-punct",dict(access="A_")),
  ("access-large",dict(access="A"*257)),("secret-empty",dict(secret="")),
  ("secret-space",dict(secret="a b")),("secret-large",dict(secret="A"*4097)),
  ("token-empty",dict(token="")),("token-space",dict(token="a b")),("token-large",dict(token="A"*16385))]:
  add("invalid-"+label,**kw)
 for i,t in enumerate(["","20240230T010203Z","19000229T010203Z","20241010T240000Z",
  "20241010T236000Z","20241010T010261Z","20241010t010203Z","20241010T010203z","20241010T010203Zx"]):
  add("invalid-date-"+str(i),time=t)
 rng=random.Random(0x5753534947)
 letters="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
 graphic="".join(chr(i) for i in range(33,127))
 special="abAZ09/+=&% .~\n\0空😀"
 for i in range(256):
  params={};count=rng.randrange(0,25)
  while len(params)<count:
   name="".join(rng.choice(special) for _ in range(rng.randrange(0,12)))
   params[name]="".join(rng.choice(special) for _ in range(rng.randrange(0,50)))
  if i%7==0:params["X-Amz-Date"]="caller"
  if i%11==0:params["X-Amz-Security-Token"]="kept-if-absent"
  if i%13==0:params["X-Amz-Signature"]="existing"
  add("random-"+str(i),access="".join(rng.choice(letters) for _ in range(rng.randrange(1,40))),
   secret="".join(rng.choice(graphic) for _ in range(rng.choice([1,60,61,64,65,128,4096]))),
   token=None if rng.randrange(3)==0 else "".join(rng.choice(graphic) for _ in range(rng.randrange(1,80))),
   region="".join(rng.choice(special) for _ in range(rng.randrange(0,50))),params=list(params.items()))
 return result
def input_line(case):
 values=[case["access"].encode(),case["secret"].encode(),(case["token"] or "").encode(),b"",
         case["region"].encode(),case["time"].encode(),case["url"].encode()]
 cols=[x.hex() for x in values];cols[3]="0" if case["token"] is None else "1";cols.append(str(len(case["params"])))
 for k,v in case["params"]:cols.extend([k.encode().hex(),v.encode().hex()])
 return "\t".join(cols)
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True)
    p.add_argument("--cargo",default=shutil.which("cargo"));p.add_argument("--rustc",default=shutil.which("rustc"))
    p.add_argument("--fixture",type=Path,default=HERE/"data/aws_presign_original.json")
    a=p.parse_args()
    if not a.cargo or not a.rustc:p.error("--cargo and --rustc required")
    output=a.output.resolve()
    if output.exists():p.error("--output must be new")
    source=ROOT/"rust/crates/pipecat-aws-common/src/auth.rs";source_lock=ROOT/"rust/Cargo.lock";bridge=HERE/"aws_presign_oracle.rs"
    before={str(x):digest(x) for x in (source,source_lock,bridge)}
    original={(x["name"],x["version"]):x for x in tomllib.loads(source_lock.read_text())["package"] if "checksum" in x}
    output.mkdir(parents=True);(output/"src").mkdir()
    shutil.copyfile(source,output/"src/original_auth.rs");shutil.copyfile(bridge,output/"src/main.rs");shutil.copyfile(source_lock,output/"Cargo.lock")
    (output/"Cargo.toml").write_text('[package]\nname="aws-presign-oracle"\nversion="0.0.0"\nedition="2021"\n'
        '[dependencies]\nchrono={version="=0.4.45",default-features=false,features=["clock"]}\n'
        'hmac="=0.12.1"\nsha2="=0.10.9"\nurl="=2.5.8"\nreqwest={version="=0.12.28",default-features=false}\n')
    cargo,rustc=str(Path(a.cargo).resolve()),str(Path(a.rustc).resolve())
    command=[cargo,"build","--release","--offline"]
    env=dict(os.environ,RUSTC=rustc,CARGO_TARGET_DIR=str(output/"target"))
    r=subprocess.run(command,cwd=output,env=env,capture_output=True,text=True,timeout=360)
    if r.returncode:raise RuntimeError(r.stderr or r.stdout)
    dependencies=[]
    for x in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
        if x["name"]=="aws-presign-oracle":continue
        pin=original.get((x["name"],x["version"]))
        if pin is None or any(x.get(k)!=pin.get(k) for k in ("source","checksum")):
            raise ValueError("oracle dependency differs from original Cargo.lock: "+repr(x))
        dependencies.append(x)
    if before!={str(x):digest(x) for x in (source,source_lock,bridge)}:raise ValueError("oracle sources changed during build")
    artifact=output/"target/release/aws-presign-oracle";data=cases()
    inp="\n".join(input_line(c) for c in data)+"\n"
    r=subprocess.run([str(artifact)],input=inp,capture_output=True,text=True,timeout=90,check=True)
    lines=r.stdout.splitlines()
    if len(lines)!=len(data):raise ValueError("oracle output count differs")
    for c,line in zip(data,lines):
        cols=line.split("\t")
        if cols[0]=="ERR":c["original"]=dict(ok=False,stage=cols[1])
        else:
            if cols[0]!="OK":raise ValueError(line)
            if len(cols)!=6:raise ValueError("wrong presign output")
            c["original"]=dict(ok=True,baseurl_hex=cols[1],host_hex=cols[2],path_hex=cols[3],
                               signed_url_hex=cols[4],debug_hex=cols[5])
    receipt=dict(schema="pipecat.hia.aws-presign-oracle-build.v1",test_only=True,
        original_auth_sha256=digest(source),original_lock_sha256=digest(source_lock),
        bridge_sha256=digest(bridge),artifact_sha256=digest(artifact),dependencies=dependencies,
        command=command,rustc=subprocess.check_output([rustc,"--version"],text=True).strip(),
        cargo=subprocess.check_output([cargo,"--version"],text=True).strip(),
        input_sha256=hashlib.sha256(inp.encode()).hexdigest(),
        output_sha256=hashlib.sha256(r.stdout.encode()).hexdigest(),cases=len(data))
    (output/"aws-presign-oracle.build.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    a.fixture.parent.mkdir(parents=True,exist_ok=True)
    a.fixture.write_text(json.dumps(dict(schema="pipecat.hia.aws-presign-original.v1",receipt=receipt,cases=data),indent=2,ensure_ascii=False)+"\n")
    print(json.dumps(dict(status="PASS",cases=len(data),success=sum(c["original"]["ok"] for c in data),
                         fixture=str(a.fixture),source_sha256=digest(source),artifact_sha256=digest(artifact))))
if __name__=="__main__":main()
