#!/usr/bin/env python3
"""Build an independent pinned Rust/hardware square-root test reference."""
import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True)
    p.add_argument("--rustc",default=shutil.which("rustc"));args=p.parse_args()
    if not args.rustc:p.error("--rustc is required")
    if args.output.exists():p.error("--output must be new")
    rustc=str(Path(args.rustc).resolve(strict=True))
    version=subprocess.check_output([rustc,"-vV"],text=True)
    if "release: 1.98.0\n" not in version:raise ValueError("oracle requires pinned Rust 1.98.0")
    source=Path(__file__).with_name("sqrt_oracle.rs");raw=source.read_bytes()
    args.output.mkdir(parents=True);local=args.output/source.name;local.write_bytes(raw)
    artifact=args.output/"libsqrt_oracle.so"
    command=[rustc,"--edition=2021","--crate-name","sqrt_oracle","--crate-type=cdylib",
             "-C","opt-level=2","-C","panic=abort","-C","target-cpu=x86-64",str(local),"-o",str(artifact)]
    subprocess.run(command,check=True,capture_output=True,text=True,timeout=120)
    if source.read_bytes()!=raw:raise ValueError("oracle source changed")
    receipt=dict(schema="pipecat.hia.sqrt-oracle.v1",test_only=True,source_sha256=hashlib.sha256(raw).hexdigest(),
                 artifact_sha256=hashlib.sha256(artifact.read_bytes()).hexdigest(),rustc_version=version,command=command)
    artifact.with_suffix(".json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(status="PASS",artifact=str(artifact))))
if __name__=="__main__":main()
