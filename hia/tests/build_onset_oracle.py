#!/usr/bin/env python3
"""Compile the complete original onset/PCM modules plus exact-span test observations."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import subprocess
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
ADAPTER=HERE/"onset_oracle.rs"
SOURCES=["rust/crates/pipecat-audio/src/"+name+".rs" for name in ("onset","pcm","lib")]
RELEASE="1.98.0"
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def source_hashes():return {path:digest(ROOT/path) for path in SOURCES}
def load(path):
    path=Path(path).resolve(strict=True)
    receipt=json.loads((path.parent/"receipt.json").read_text())
    if (receipt.get("schema")!="pipecat.hia.onset-original-oracle.v1"
        or receipt.get("original_sources")!=source_hashes()
        or receipt.get("adapter_sha256")!=digest(ADAPTER)
        or receipt.get("builder_sha256")!=digest(__file__)
        or receipt.get("artifact_sha256")!=digest(path)
        or receipt.get("rust_release")!=RELEASE):
        raise ValueError("onset original oracle source/adapter/compiler binding mismatch")
    lib=C.CDLL(str(path))
    prefix=[C.c_void_p,C.c_uint64,C.c_uint32,C.c_uint32]
    suffix=[C.c_void_p,C.c_uint64]
    signatures={"default":prefix+suffix,"config":prefix+[C.c_uint64]*4+suffix,
        "prepared":prefix+[C.c_uint64]*4+suffix,"mono":prefix+suffix,
        "default_config":[C.c_uint32]+suffix,"gate":[C.c_uint64]}
    for name,args in signatures.items():
        fn=getattr(lib,"oracle_onset_"+name);fn.argtypes=args
        fn.restype=C.c_uint64 if name=="gate" else C.c_uint32
    lib.receipt=receipt
    return lib
def build(output,rustc):
    output=Path(output).absolute()
    if output.exists():raise ValueError("oracle output must be a new directory")
    compiler=Path(rustc).resolve(strict=True)
    version=subprocess.check_output([str(compiler),"-vV"],text=True,timeout=20)
    if "release: "+RELEASE+"\n" not in version:raise ValueError("requires Rust "+RELEASE)
    originals,adapter_hash,builder_hash=source_hashes(),digest(ADAPTER),digest(__file__)
    compiler_hash=digest(compiler);output.mkdir(parents=True)
    env=dict(os.environ);extracted={}
    for name in ("pcm","onset"):
        source=ROOT/("rust/crates/pipecat-audio/src/"+name+".rs")
        target=output/("original_"+name+".rs")
        raw=source.read_text()
        target.write_text("\n".join("//"+line[3:] if line.startswith("//!") else line for line in raw.split("\n")))
        env["PIPECAT_ONSET_"+("SOURCE" if name=="onset" else "PCM")]=str(target)
        extracted[name]=digest(target)
    raw=(ROOT/SOURCES[0]).read_text()
    def unique(anchor):
        if raw.count(anchor)!=1:raise ValueError("ambiguous original anchor: "+anchor)
        return raw.index(anchor)
    n=unique("    let n = pcm.len() / format.frame_bytes();")
    mono=unique("    let mono: Vec<f64> = pcm")
    gate=unique("    let gate = 10.0_f64.powf(config.threshold_db / 20.0);")
    padding=unique("    let padding = frame / 2;")
    rounded=unique("    let rounded = |n: f64| -> Result<usize> {")
    gate_line=raw[gate:padding]
    spans=[(n,gate),(mono,gate),(padding,len(raw)),(rounded,n),(gate,padding)]
    helper=("fn original_prepared(pcm:&[u8],sample_rate:u32,channels:u16,frame:usize,hop:usize,"
        "minimum_windows:usize,gate:f64)->Result<Option<usize>> {\n"
        "    if sample_rate==0 {return Ok(None);}\n"
        "    let format=PcmFormat::new(sample_rate,channels)?;\n"+raw[n:gate]+raw[padding:]+
        "\nfn original_mono(pcm:&[u8],sample_rate:u32,channels:u16)->Result<Vec<f64>> {\n"
        "    let format=PcmFormat::new(sample_rate,channels)?;\n"+raw[mono:gate]+"    Ok(mono)\n}\n"+
        "\nfn original_default_configuration(sample_rate:u32)->Result<[u64;4]> {\n"
        "    let config=SpeechOnsetConfig::default();\n"+raw[rounded:n]+gate_line+
        "    Ok([frame as u64,hop as u64,minimum_windows as u64,gate.to_bits()])\n}\n"+
        "\nfn original_gate(config:SpeechOnsetConfig)->f64 {\n"+gate_line+"    gate\n}\n")
    target=output/"original_observations.rs";target.write_text(helper)
    env["PIPECAT_ONSET_EXTRACTED"]=str(target)
    local=output/ADAPTER.name;local.write_bytes(ADAPTER.read_bytes())
    artifact=output/"libonset_oracle.so"
    command=[str(compiler),"--edition=2021","--crate-name","pipecat_onset_original",
        "--crate-type=cdylib","-C","opt-level=2","-C","panic=abort","-C","target-cpu=x86-64",
        str(local),"-o",str(artifact)]
    result=subprocess.run(command,env=env,capture_output=True,text=True,timeout=120)
    (output/"rustc.stdout.log").write_text(result.stdout)
    (output/"rustc.stderr.log").write_text(result.stderr)
    if result.returncode:raise ValueError("original onset build failed: "+result.stderr)
    if (source_hashes()!=originals or digest(ADAPTER)!=adapter_hash or digest(__file__)!=builder_hash
        or digest(compiler)!=compiler_hash):raise ValueError("oracle inputs changed while compiling")
    receipt=dict(schema="pipecat.hia.onset-original-oracle.v1",original_sources=originals,
        extracted_sources=extracted,extracted_observations_sha256=digest(target),
        extracted_spans=[dict(start=len(raw[:a].encode()),end=len(raw[:b].encode()),
                             sha256=hashlib.sha256(raw[a:b].encode()).hexdigest()) for a,b in spans],
        adapter_sha256=adapter_hash,builder_sha256=builder_hash,artifact_sha256=digest(artifact),
        rust_release=RELEASE,rustc_sha256=compiler_hash,rustc_verbose_version=version,
        command=command,production_dependency=False,
        source_transform="Complete original PCM/onset modules; only module doc comments changed to ordinary comments",
        prepared_role="Exact original body after time/gate preparation; accepts prepared integers and gate",
        observation_role="Exact source spans for downmix/default preparation/gate; ABI and AudioError type shell only")
    (output/"receipt.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    return artifact
def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc",required=True);parser.add_argument("--output",required=True)
    args=parser.parse_args();print(json.dumps({"oracle":str(build(args.output,args.rustc))}))
if __name__=="__main__":main()
