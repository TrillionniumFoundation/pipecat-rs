#!/usr/bin/env python3
"""Build the independent Rust scalar binary64 oracle and native benchmark driver."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
import subprocess
HERE=Path(__file__).resolve().parent
SOURCE=HERE/"float64_pcm16_fast_oracle.rs"
RELEASE="1.98.0"
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def load(path):
    path=Path(path).resolve(strict=True)
    receipt=json.loads((path.parent/"receipt.json").read_text())
    if (receipt.get("schema")!="pipecat.hia.float64-pcm16-fast-scalar-oracle.v1"
        or receipt.get("source_sha256")!=digest(SOURCE)
        or receipt.get("builder_sha256")!=digest(__file__)
        or receipt.get("artifact_sha256")!=digest(path)
        or receipt.get("rust_release")!=RELEASE
        or receipt.get("original_pipecat_source") is not False):
        raise ValueError("PCM16 scalar oracle identity mismatch")
    lib=C.CDLL(str(path));ptr=C.c_void_p;word=C.c_uint64
    signatures={"oracle_pcm16_fast":([word,C.c_int16],word),"oracle_pcm16_fast_mxcsr":([],C.c_uint32),
        "oracle_pcm16_fast_exhaustive":([word,ptr,ptr,ptr,ptr,ptr],C.c_uint32),
        "oracle_pcm16_fast_batch":([ptr,ptr,word,ptr,ptr,ptr,ptr,ptr],C.c_uint32),
        "oracle_pcm16_fast_benchmark":([ptr,ptr,word,word,C.c_uint32,ptr,ptr],word)}
    for name,(args,result) in signatures.items():
        fn=getattr(lib,name);fn.argtypes=args;fn.restype=result
    lib.receipt=receipt
    return lib

def build(output,rustc):
    output=Path(output).absolute()
    if output.exists():raise ValueError("oracle output must be a new directory")
    compiler=Path(rustc).resolve(strict=True)
    version=subprocess.check_output([str(compiler),"-vV"],text=True,timeout=20)
    if "release: "+RELEASE+"\n" not in version:raise ValueError("requires Rust "+RELEASE)
    source_hash,builder_hash,compiler_hash=digest(SOURCE),digest(__file__),digest(compiler)
    output.mkdir(parents=True)
    local=output/SOURCE.name;local.write_bytes(SOURCE.read_bytes())
    artifact=output/"libfloat64_pcm16_fast_oracle.so"
    command=[str(compiler),"--edition=2021","--crate-name","pipecat_pcm16_fast_scalar_oracle",
        "--crate-type=cdylib","-C","opt-level=2","-C","panic=abort","-C","target-cpu=x86-64",
        str(local),"-o",str(artifact)]
    result=subprocess.run(command,capture_output=True,text=True,timeout=120)
    (output/"rustc.stdout.log").write_text(result.stdout)
    (output/"rustc.stderr.log").write_text(result.stderr)
    if result.returncode:raise ValueError("independent scalar oracle failed: "+result.stderr)
    if digest(SOURCE)!=source_hash or digest(__file__)!=builder_hash or digest(compiler)!=compiler_hash:
        raise ValueError("oracle inputs changed during compilation")
    receipt=dict(schema="pipecat.hia.float64-pcm16-fast-scalar-oracle.v1",source_sha256=source_hash,
        builder_sha256=builder_hash,artifact_sha256=digest(artifact),rust_release=RELEASE,
        rustc_sha256=compiler_hash,rustc_verbose_version=version,command=command,
        original_pipecat_source=False,production_dependency=False,
        role="Independent scalar hardware binary64 oracle and test-only driver of native function pointers",
        raw_nan_payload_preserved=True,comparison_policy="canonical positive quiet NaN, matching frozen float64_ops")
    (output/"receipt.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    return artifact

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc",required=True);parser.add_argument("--output",required=True)
    args=parser.parse_args();print(json.dumps({"oracle":str(build(args.output,args.rustc))}))
if __name__=="__main__":main()
