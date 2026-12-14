#!/usr/bin/env python3
"""Build the full original crate plus verbatim collected-body spans, without transport."""
from __future__ import annotations
import argparse,gzip,hashlib,io,json,os,random,shutil,struct,subprocess,tomllib,zlib
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
CLIENT=ROOT/"rust/crates/pipecat-aws-bedrock/src/client.rs"
MAX=1<<20
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def input_line(c):return json.dumps({k:v for k,v in c.items() if k!="original"},ensure_ascii=False,separators=(",",":"),sort_keys=True)


def body(parts):return {"output":{"message":{"content":parts}}}
def cases():
 out=[]
 def add(label,value,limit=MAX):
  raw=value if isinstance(value,bytes) else json.dumps(value,separators=(",",":"),ensure_ascii=False).encode()
  out.append(dict(label=label,body_hex=raw.hex(),max_output=limit))
 for value in [None,True,False,0,1,"",[],{},{"output":None},{"output":{"message":None}},{"output":{"message":{}}}]:
  add("missing-"+str(len(out)),value)
 for value in [None,True,0,"x",{},[],[{}],[None,False,1,"text",[],{},{"text":None},{"text":False},{"text":""}]]:
  add("content-"+str(len(out)),body(value))
 for text in ["","hello","a\0b","é中😀","\n\r\t\\\"","x"*4096]:
  add("text-"+str(len(out)),body([{"text":text},{"text":"later"}]))
  for limit in [0,1,len(text.encode()),len(text.encode())+1,(1<<64)-1]:
   add("text-limit-"+str(len(out)),body([{"text":text}]),limit)
 for parts in [[{"text":"first"},{"text":"second"}],[{"text":""},{"other":"skip"},{"text":"later"}],
  [{"text":1},{"text":"found"}],[{"text":"a"},{"text":"z"*1000}],[{"text":"z"*1000},{"text":"a"}],
  [{"text":{"text":"nested"}},{"text":["array"]}]]:
  for limit in [1,10,MAX]:add("first-nonempty-"+str(len(out)),body(parts),limit)
 duplicates=[
  b'{"output":{"message":{"content":[{"text":"a","text":"b"}]}}}',
  b'{"output":{"message":{"content":[{"text":"a","\\u0074ext":"b"}]}}}',
  b'{"output":{"message":{"content":[{"text":"a","text":""},{"text":"c"}]}}}',
  b'{"output":null,"output":{"message":{"content":[{"text":"ok"}]}}}',
  b'{"output":{"message":{"content":[{"text":"ok"}]}},"output":null}',
  b'{"out\\u0070ut":{"message":{"content":[{"te\\u0078t":"ok"}]}}}',
  b'{"output":{"message":{"content":[],"content":[{"text":"ok"}]}}}',
  b'{"output":{"message":{"content":[{"text":"ok"}]}},"ignored":1e309}',
  b'{"output":{"message":{"content":[{"text":"ok"}]}},"ignored":1e-9999}',
  b'{"output":{"message":{"content":[{"text":"ok"}]}},"ignored":18446744073709551616}',
  b'{"output":{"message":{"content":[{"text":"ok"}]}},"ignored":"\\ud800"}',
  b'{"output":{"message":{"content":[{"text":"\\ud83d\\ude00"}]}}}',
  b'{"output":{"message":{"content":[{"text":"\\u0000"}]}}}']
 for raw in duplicates:
  for limit in [0,1,MAX]:add("duplicates-value-"+str(len(out)),raw,limit)
 malformed=[b"",b" ",b"\xef\xbb\xbf{}",b"\xff",b"{}x",b"{} {}",b'{"output":}',b'{"x":[1,]}',
  b'{"output":{"message":{"content":[{"text":"\xff"}]}}}',b'{"output":{"message":{"content":[{"text":"\xed\xa0\x80"}]}}}',
  b'{"output":{"message":{"content":[{"text":"\xf0\x80\x80\x80"}]}}}',
  b'{"output":{"message":{"content":[{"text":"\\ud800x"}]}}}',b"NaN",b"Infinity",b"1e309"]
 for raw in malformed:
  for limit in [0,MAX]:add("invalid-json-"+str(len(out)),raw,limit)
 for depth in [120,123,124,125,126,127,128,129]:
  raw=b'{"output":{"message":{"content":[{"text":"first"},'+b"["*depth+b"0"+b"]"*depth+b"]}}}"
  add("depth-"+str(depth),raw)
 for cp in [0,1,0x7f,0x80,0x7ff,0x800,0xd7ff,0xe000,0xffff,0x10000,0x10ffff]:
  add("unicode-"+hex(cp),body([{"text":chr(cp)}]))
 rng=random.Random(0x434F4E5645525345)
 for i in range(256):
  parts=[]
  for j in range(rng.randrange(0,12)):
   variant=rng.randrange(6)
   if variant==0:part={"text":"".join(rng.choice("abé中😀\n\0") for _ in range(rng.randrange(0,24)))}
   elif variant==1:part={"text":None}
   elif variant==2:part={"text":""}
   elif variant==3:part={"ignored":[1,True,None]}
   elif variant==4:part=[]
   else:part=None
   parts.append(part)
  add("seeded-"+str(i),body(parts),rng.choice([0,1,8,32,MAX]))
 add("many-nontext",body([{}]*4096+[{"text":"last"}]))
 empty=json.dumps(body([{"text":""}]),separators=(",",":")).encode()
 full=body([{"text":"x"*(MAX-len(empty))}])
 add("full-source",full)
 add("full-source-limit",full,MAX-len(empty)-1)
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


def probe_source():
 raw=CLIENT.read_bytes();entry=raw.index(b"    pub async fn converse(")
 guard_start=raw.index(b"        if max_output_bytes == 0 {",entry)
 guard_end=raw.index(b"        self.prepare(&request, false)?;",guard_start)
 body_start=raw.index(b"            let value: Value = serde_json::from_slice(&data)",entry)
 marker=b"            Ok(None)";body_end=raw.index(marker,body_start)+len(marker)
 spans=[]
 def take(name,start,end):
  value=raw[start:end];spans.append(dict(name=name,start=start,end=end,sha256=hashlib.sha256(value).hexdigest()))
  return value.decode()
 helpers=[]
 for name in ["invalid","protocol"]:
  start=raw.index(("fn "+name+"(").encode());end=raw.index(b"\n}",start)+2
  helpers.append(take(name,start,end))
 guard=take("positive_limit",guard_start,guard_end)
 selection=take("collected_json_selection",body_start,body_end)
 source=("use serde_json::Value;\nuse pipecat_services::ServiceError;\n"+"\n".join(helpers)+"\n"
  "pub fn decode(data:Vec<u8>,max_output_bytes:usize)->Result<Option<String>,ServiceError>{\n"+guard+selection+"\n}\n")
 return source,spans

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True)
 p.add_argument("--cargo",required=True);p.add_argument("--rustc",required=True);p.add_argument("--target-cache",type=Path)
 p.add_argument("--fixture",type=Path,default=HERE/"data/bedrock_converse_original.json.gz")
 a=p.parse_args();output=a.output.resolve()
 if output.exists():p.error("--output must be new")
 bridge=HERE/"bedrock_converse_oracle.rs";lock=ROOT/"rust/Cargo.lock"
 snapshot=source_snapshot();bridgehash=digest(bridge);source,spans=probe_source()
 pins={(x["name"],x["version"]):x for x in tomllib.loads(lock.read_text())["package"]}
 serde_versions=[v for n,v in pins if n=="serde_json"]
 if len(serde_versions)!=1:raise ValueError("ambiguous original serde_json pin")
 output.mkdir(parents=True);(output/"src").mkdir()
 shutil.copyfile(bridge,output/"src/main.rs");shutil.copyfile(lock,output/"Cargo.lock")
 (output/"src/converse_probe.rs").write_text(source)
 manifest='[package]\nname="bedrock-converse-oracle"\nversion="0.0.0"\nedition="2021"\n[dependencies]\n'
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
  if x["name"]=="bedrock-converse-oracle":continue
  pin=pins.get((x["name"],x["version"]))
  if pin is None or any(x.get(k)!=pin.get(k) for k in ["source","checksum"]):raise ValueError("dependency drift: "+repr(x))
  dependencies.append(x)
 if source_snapshot()!=snapshot or digest(bridge)!=bridgehash:raise ValueError("original sources changed during oracle build")
 artifact=output/"target/release/bedrock-converse-oracle";data=cases()
 transcript="\n".join(input_line(c) for c in data)+"\n"
 result=subprocess.run([str(artifact)],input=transcript,capture_output=True,text=True,check=True,timeout=180)
 lines=result.stdout.splitlines()
 if len(lines)!=len(data):raise ValueError("oracle output count differs")
 for c,line in zip(data,lines):
  c["original"]=json.loads(line)
 receipt=dict(schema="pipecat.hia.bedrock-converse-oracle-build.v1",test_only=True,
  sources=snapshot,original_client_sha256=digest(CLIENT),original_lock_sha256=digest(lock),
  bridge_sha256=bridgehash,probe_spans=spans,probe_sha256=hashlib.sha256(source.encode()).hexdigest(),artifact_sha256=digest(artifact),dependencies=dependencies,command=command,
  rustc=subprocess.check_output([rustc,"--version"],text=True).strip(),
  cargo=subprocess.check_output([cargo,"--version"],text=True).strip(),
  input_sha256=hashlib.sha256(transcript.encode()).hexdigest(),output_sha256=hashlib.sha256(result.stdout.encode()).hexdigest(),
  cases=len(data))
 (output/"bedrock-converse-oracle.build.json").write_text(json.dumps(receipt,indent=2)+"\n")
 a.fixture.parent.mkdir(parents=True,exist_ok=True)
 payload=(json.dumps(dict(schema="pipecat.hia.bedrock-converse-original.v1",receipt=receipt,cases=data,original_output=result.stdout),separators=(",",":"),ensure_ascii=False)+"\n").encode("utf-8")
 if a.fixture.suffix!=".gz":raise ValueError("--fixture must end in .gz")
 compressed=io.BytesIO()
 with gzip.GzipFile(filename="",mode="wb",fileobj=compressed,mtime=0) as archive:archive.write(payload)
 a.fixture.write_bytes(compressed.getvalue())
 print(json.dumps(dict(status="PASS",cases=len(data),fixture=str(a.fixture),
  raw_bytes=len(payload),raw_sha256=hashlib.sha256(payload).hexdigest(),compressed_bytes=len(compressed.getvalue()),
  original_client_sha256=digest(CLIENT),artifact_sha256=digest(artifact))))
if __name__=="__main__":main()
