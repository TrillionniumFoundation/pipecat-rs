#!/usr/bin/env python3
"""Build and execute the full unchanged original AWS auth.rs for POST fixtures."""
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
             token="TOKEN/+=",region="us-east-1",service="polly",time="20241010T010203Z",
             url="https://polly.us-east-1.amazonaws.com/v1/speech",uri="/v1/speech",
             body_hex=b'{"Text":"hello","OutputFormat":"pcm"}'.hex())

def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def body(case):
    if "body_pattern" in case:
        p=bytes.fromhex(case["body_pattern"]);n=case["body_length"]
        return (p*((n+len(p)-1)//len(p)))[:n]
    return bytes.fromhex(case["body_hex"])
def cases():
    result=[]
    def add(label,**kw):
        c=dict(DEFAULT);c.update(kw);c["label"]=label;result.append(c)
    add("original-polly-fixed-fixture")
    add("no-session-token",token=None)
    for n in [0,1,2,7,31,32,55,56,57,63,64,65,119,120,127,128,129,255,256,1023,1024,4096,1048576]:
        add("body-"+str(n),body_pattern="00ff417f800a",body_length=n)
    for n in [1,59,60,61,63,64,65,120,121,255,256,4095,4096]:
        add("secret-"+str(n),secret=("+/=-AZaz09"*500)[:n])
    for n in [1,2,31,64,255,256]:
        add("access-"+str(n),access=("AZaz09"*50)[:n])
    for n in [1,63,64,65,1024,16384]:
        add("token-"+str(n),token=("TOKEN/+=.:%"*2000)[:n])
    for i,url in enumerate([
        "https://EXAMPLE.COM:443/", "https://example.com:8443/",
        "http://127.0.0.1:80/a", "http://127.0.0.1:9000/a",
        "https://[::1]/a","https://[::1]:8443/a","https://[2001:db8::abcd]:65535/a",
        "https://bücher.example/a","https://example.com./a","mailto:dummy@example.com",
    ]):add("host-"+str(i),url=url)
    for i,uri in enumerate(["/","//","/a/../b","/%2F%ff","/空/格","/a b","/\0x","/\tx","/\x7f","/😀/x"]):
        add("raw-uri-"+str(i),uri=uri)
    for i,time in enumerate(["00000101T000000Z","00000229T010260Z","19000228T235959Z",
        "20000229T235960Z","20240101T000060Z","99991231T235959Z"]):
        add("chrono-valid-"+str(i),time=time)
    for i,service in enumerate(["a","-","-x-","9",("a-"*32)[:63]]):add("service-"+str(i),service=service)
    for i,region in enumerate(["a","0","cn-north-1","a--b","a"*63]):add("region-"+str(i),region=region)
    invalid=[
        ("access-empty",dict(access="")),("access-punct",dict(access="A_")),
        ("access-large",dict(access="a"*257)),("access-utf8",dict(access="秘")),
        ("secret-empty",dict(secret="")),("secret-space",dict(secret="a b")),
        ("secret-control",dict(secret="a\nb")),("secret-large",dict(secret="a"*4097)),
        ("token-empty",dict(token="")),("token-space",dict(token="a b")),
        ("token-large",dict(token="x"*16385)),("token-utf8",dict(token="密")),
        ("region-empty",dict(region="")),("region-prefix",dict(region="-a")),
        ("region-suffix",dict(region="a-")),("region-uppercase",dict(region="US-east-1")),
        ("region-large",dict(region="a"*64)),("service-empty",dict(service="")),
        ("service-space",dict(service="a b")),("service-upper",dict(service="POLLY")),
        ("service-large",dict(service="a"*64)),
    ]
    for label,kw in invalid:add("invalid-"+label,**kw)
    for i,time in enumerate(["","20240230T010203Z","19000229T010203Z","20241010T240000Z",
        "20241010T236000Z","20241010T010261Z","20241010t010203Z","20241010T010203z",
        "20241010T010203Zx","-0010101T000000Z","20241301T000000Z","20240001T000000Z"]):
        add("invalid-date-"+str(i),time=time)
    for i,uri in enumerate(["","a","/\r","/\n","/?","/#"]):add("invalid-uri-"+str(i),uri=uri)
    rng=random.Random(0x5349475634)
    alphabet="abcdefghijklmnopqrstuvwxyz0123456789"
    graphic="".join(chr(i) for i in range(33,127))
    for i in range(256):
        keylen=rng.choice([1,7,60,61,64,65,100,255,4096])
        t=None if rng.randrange(3)==0 else "".join(rng.choice(graphic) for _ in range(rng.randrange(1,80)))
        add("random-"+str(i),access="".join(rng.choice(alphabet.upper()) for _ in range(rng.randrange(1,50))),
            secret="".join(rng.choice(graphic) for _ in range(keylen)),token=t,
            region="".join(rng.choice(alphabet+"-") for _ in range(rng.randrange(1,40))).strip("-") or "a",
            service="".join(rng.choice(alphabet+"-") for _ in range(rng.randrange(1,40))),
            uri="/"+rng.choice(["v1/speech","a%2Fb","空/😀","a/../b","x y","\0x"]),
            body_hex=bytes(rng.randrange(256) for _ in range(rng.randrange(0,600))).hex())
    return result
def input_line(case):
    vals=[case["access"].encode(),case["secret"].encode(),(case["token"] or "").encode(),
          b"",case["region"].encode(),case["service"].encode(),case["time"].encode(),
          case["url"].encode(),case["uri"].encode(),body(case)]
    out=[x.hex() for x in vals];out[3]="0" if case["token"] is None else "1"
    return "\t".join(out)
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True)
    p.add_argument("--cargo",default=shutil.which("cargo"));p.add_argument("--rustc",default=shutil.which("rustc"))
    p.add_argument("--fixture",type=Path,default=HERE/"data/aws_sigv4_original.json")
    a=p.parse_args()
    if not a.cargo or not a.rustc:p.error("--cargo and --rustc required")
    output=a.output.resolve()
    if output.exists():p.error("--output must be new")
    source=ROOT/"rust/crates/pipecat-aws-common/src/auth.rs";source_lock=ROOT/"rust/Cargo.lock";bridge=HERE/"aws_sigv4_oracle.rs"
    before={str(x):digest(x) for x in (source,source_lock,bridge)}
    original={(x["name"],x["version"]):x for x in tomllib.loads(source_lock.read_text())["package"] if "checksum" in x}
    output.mkdir(parents=True);(output/"src").mkdir()
    shutil.copyfile(source,output/"src/original_auth.rs");shutil.copyfile(bridge,output/"src/main.rs");shutil.copyfile(source_lock,output/"Cargo.lock")
    (output/"Cargo.toml").write_text('[package]\nname="aws-sigv4-oracle"\nversion="0.0.0"\nedition="2021"\n'
        '[dependencies]\nchrono={version="=0.4.45",default-features=false,features=["clock"]}\n'
        'hmac="=0.12.1"\nsha2="=0.10.9"\nurl="=2.5.8"\nreqwest={version="=0.12.28",default-features=false}\n')
    cargo,rustc=str(Path(a.cargo).resolve()),str(Path(a.rustc).resolve())
    command=[cargo,"build","--release","--offline"]
    env=dict(os.environ,RUSTC=rustc,CARGO_TARGET_DIR=str(output/"target"))
    r=subprocess.run(command,cwd=output,env=env,capture_output=True,text=True,timeout=360)
    if r.returncode:raise RuntimeError(r.stderr or r.stdout)
    dependencies=[]
    for x in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
        if x["name"]=="aws-sigv4-oracle":continue
        pin=original.get((x["name"],x["version"]))
        if pin is None or any(x.get(k)!=pin.get(k) for k in ("source","checksum")):
            raise ValueError("oracle dependency differs from original Cargo.lock: "+repr(x))
        dependencies.append(x)
    if before!={str(x):digest(x) for x in (source,source_lock,bridge)}:raise ValueError("oracle sources changed during build")
    artifact=output/"target/release/aws-sigv4-oracle";data=cases()
    inp="\n".join(input_line(c) for c in data)+"\n"
    r=subprocess.run([str(artifact)],input=inp,capture_output=True,text=True,timeout=90,check=True)
    lines=r.stdout.splitlines()
    if len(lines)!=len(data):raise ValueError("oracle output count differs")
    for c,line in zip(data,lines):
        cols=line.split("\t")
        if cols[0]=="ERR":c["original"]=dict(ok=False,stage=cols[1])
        else:
            if cols[0]!="OK":raise ValueError(line)
            headers=[]
            for col in cols[2:]:
                name,value,sensitive=col.split(":")
                headers.append(dict(name=name,value_hex=value,sensitive=sensitive=="1"))
            c["original"]=dict(ok=True,host_hex=cols[1],headers=headers)
    receipt=dict(schema="pipecat.hia.aws-sigv4-oracle-build.v1",test_only=True,
        original_auth_sha256=digest(source),original_lock_sha256=digest(source_lock),
        bridge_sha256=digest(bridge),artifact_sha256=digest(artifact),dependencies=dependencies,
        command=command,rustc=subprocess.check_output([rustc,"--version"],text=True).strip(),
        cargo=subprocess.check_output([cargo,"--version"],text=True).strip(),
        input_sha256=hashlib.sha256(inp.encode()).hexdigest(),
        output_sha256=hashlib.sha256(r.stdout.encode()).hexdigest(),cases=len(data))
    (output/"aws-sigv4-oracle.build.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    a.fixture.parent.mkdir(parents=True,exist_ok=True)
    a.fixture.write_text(json.dumps(dict(schema="pipecat.hia.aws-sigv4-original.v1",receipt=receipt,cases=data),indent=2,ensure_ascii=False)+"\n")
    print(json.dumps(dict(status="PASS",cases=len(data),success=sum(c["original"]["ok"] for c in data),
                         fixture=str(a.fixture),source_sha256=digest(source),artifact_sha256=digest(artifact))))
if __name__=="__main__":main()
