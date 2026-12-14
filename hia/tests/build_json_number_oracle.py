#!/usr/bin/env python3
"""Link an independent Number oracle to the pinned unchanged serde_json build."""
from __future__ import annotations
import argparse
import ctypes as C
import json
from pathlib import Path
import shutil
import subprocess
import sys
from build_serde_json_oracle import PINS
from build_json_string_oracle import digest, validate_profile

HERE=Path(__file__).resolve().parent
SOURCE=HERE/"json_number_oracle.rs"

def load(path):
    path=Path(path).resolve(strict=True)
    receipt=json.loads((path.parent/"json-number-oracle.build.json").read_text())
    if receipt.get("schema")!="pipecat.hia.json-number-oracle-build.v1":
        raise ValueError("unrecognized Number oracle receipt")
    validate_profile(receipt["serde_profile"])
    for key,current in (("bridge_sha256",digest(SOURCE)),
                        ("builder_sha256",digest(__file__)),
                        ("shared_sha256",digest(path))):
        if receipt.get(key)!=current:raise ValueError("Number oracle changed: "+key)
    if receipt.get("test_only") is not True:raise ValueError("oracle role mismatch")
    library=C.CDLL(str(path))
    library.pc_serde_json_number.argtypes=[C.c_void_p,C.c_uint64,C.c_uint64,C.c_uint64,
                                           C.c_void_p,C.c_uint64]
    library.pc_serde_json_number.restype=C.c_uint64
    library.pc_serde_json_number_mxcsr.argtypes=[]
    library.pc_serde_json_number_mxcsr.restype=C.c_uint32
    if library.pc_serde_json_number_mxcsr() & (0x6000|0x8000|0x40):
        raise ValueError("Number oracle needs nearest-even with FTZ/DAZ disabled")
    library.receipt=receipt
    return library

def build(destination,serde_build,rustc):
    base=Path(serde_build).resolve(strict=True)
    prior=base/"serde-json-oracle.build.json"
    receipt=json.loads(prior.read_text())
    if receipt.get("schema")!="pipecat.hia.serde-oracle-build.v1" or receipt.get("test_only") is not True:
        raise ValueError("invalid base serde oracle receipt")
    validate_profile(receipt)
    if receipt["shared_sha256"]!=digest(base/"libserde_json_oracle.so"):
        raise ValueError("base serde artifact changed")
    if receipt["bridge_sha256"]!=digest(HERE/"serde_json_oracle.rs"):
        raise ValueError("base serde bridge changed")
    compiler=Path(rustc).resolve(strict=True)
    version=subprocess.check_output([str(compiler),"--version"],text=True).strip()
    if version!=receipt["rustc"]:raise ValueError("base serde and Number need the same compiler")
    output=Path(destination).absolute()
    if output.exists() or output.is_symlink():raise ValueError("output must be new")
    output.mkdir(parents=True)
    source=SOURCE.read_bytes();builder_hash=digest(__file__)
    local=output/SOURCE.name;local.write_bytes(source)
    rlibs={name:digest(base/("lib"+name+".rlib")) for name in PINS}
    target=output/"libjson_number_oracle.so"
    command=[str(compiler),"--edition=2021","--crate-type=cdylib","-C","opt-level=2",
             "-C","target-cpu=x86-64",str(local),"--extern",
             "serde_json="+str(base/"libserde_json.rlib"),
             "-L","dependency="+str(base),"-o",str(target)]
    completed=subprocess.run(command,capture_output=True,text=True,timeout=300)
    (output/"rustc.stdout.log").write_text(completed.stdout)
    (output/"rustc.stderr.log").write_text(completed.stderr)
    if completed.returncode:raise ValueError("oracle compile failed: "+completed.stderr)
    if source!=SOURCE.read_bytes() or builder_hash!=digest(__file__):
        raise ValueError("oracle source/builder changed during compilation")
    if rlibs!={name:digest(base/("lib"+name+".rlib")) for name in PINS}:
        raise ValueError("base rlibs changed during compilation")
    profile={key:receipt[key] for key in ("default_std_profile","float_roundtrip","arbitrary_precision")}
    profile["crates"]={name:{key:crate[key] for key in ("version","commit","features","dependencies")}
                       for name,crate in receipt["crates"].items()}
    built=dict(schema="pipecat.hia.json-number-oracle-build.v1",serde_profile=profile,
               serde_receipt_sha256=digest(prior),input_rlibs_sha256=rlibs,
               bridge_sha256=digest(SOURCE),builder_sha256=builder_hash,
               shared_sha256=digest(target),rustc=version,rustc_sha256=digest(compiler),
               command=command,test_only=True)
    (output/"json-number-oracle.build.json").write_text(json.dumps(built,indent=2,sort_keys=True)+"\n")
    return target

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc",default=shutil.which("rustc"))
    parser.add_argument("--serde-build",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    if args.rustc is None:parser.error("--rustc is required")
    artifact=build(args.output,args.serde_build,args.rustc)
    load(artifact)
    print(json.dumps(dict(status="PASS",artifact=str(artifact),shared_sha256=digest(artifact))))
    return 0

if __name__=="__main__":
    try:raise SystemExit(main())
    except (ValueError,OSError,RuntimeError,subprocess.SubprocessError) as error:
        print("Number oracle refused: "+str(error),file=sys.stderr)
        raise SystemExit(1)

