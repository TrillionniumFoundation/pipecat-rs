#!/usr/bin/env python3
"""Build the test-only Rust 1.98.0 scalar oracle and explicitly regenerate controls."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import platform
import random
import subprocess
import sys

HERE = Path(__file__).resolve().parent
SOURCE = HERE / "float64_ops_oracle.rs"
RUST_RELEASE = "1.98.0"
MASK = (1 << 64)-1
ARITHMETIC = ("add","sub","mul","div")
SIGNATURES = {
    "add": ([C.c_uint64,C.c_uint64],C.c_uint64),
    "sub": ([C.c_uint64,C.c_uint64],C.c_uint64),
    "mul": ([C.c_uint64,C.c_uint64],C.c_uint64),
    "div": ([C.c_uint64,C.c_uint64],C.c_uint64),
    "from_u64": ([C.c_uint64],C.c_uint64),
    "from_i64": ([C.c_int64],C.c_uint64),
    "to_u64": ([C.c_uint64],C.c_uint64),
    "to_i64": ([C.c_uint64],C.c_int64),
    "compare": ([C.c_uint64,C.c_uint64],C.c_uint32),
    "is_finite": ([C.c_uint64],C.c_uint32),
}

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def canonical(bits):
    if bits & 0x7ff0000000000000 == 0x7ff0000000000000 and bits & 0x000fffffffffffff:
        return 0x7ff8000000000000
    return bits

def edges():
    positive = [0,1,2,3,0x000ffffffffffffe,0x000fffffffffffff,
                0x0010000000000000,0x0010000000000001,
                0x3fe0000000000000,0x3ff0000000000000,0x3ff0000000000001,
                0x4000000000000000,0x7fefffffffffffff,0x7ff0000000000000,
                0x7ff0000000000001,0x7ff8000000000000,0x7fffffffffffffff]
    return positive + [x | (1 << 63) for x in positive]

def cases():
    selected = edges()
    for a in selected:
        for b in selected:
            for name in ARITHMETIC + ("compare",):
                yield name,a,b
    rng=random.Random(0xF64C)
    for _ in range(256):
        a,b=rng.getrandbits(64),rng.getrandbits(64)
        for name in ARITHMETIC:yield name,a,b
    integers={0,MASK,1<<63,(1<<63)-1}
    for bit in range(64):
        for delta in (-2,-1,0,1,2):
            if 0 <= (1<<bit)+delta <= MASK:integers.add((1<<bit)+delta)
    integers.update(rng.getrandbits(64) for _ in range(128))
    for value in sorted(integers):
        yield "from_u64",value,None
        yield "from_i64",value,None
    for value in selected + [rng.getrandbits(64) for _ in range(256)]:
        yield "to_u64",value,None
        yield "to_i64",value,None
        yield "is_finite",value,None

def load(path):
    path=Path(path).resolve(strict=True)
    manifest=json.loads(path.with_suffix(".json").read_text())
    if manifest.get("schema") != "pipecat.float64.hardware-oracle-build.v1":
        raise ValueError("unknown float64 oracle manifest")
    if manifest.get("source_sha256") != sha(SOURCE.read_bytes()):
        raise ValueError("oracle source changed")
    if manifest.get("builder_sha256") != sha(Path(__file__).read_bytes()):
        raise ValueError("oracle builder changed")
    if manifest.get("artifact_sha256") != sha(path.read_bytes()):
        raise ValueError("oracle artifact changed")
    if manifest.get("rust_release") != RUST_RELEASE:
        raise ValueError("oracle Rust release changed")
    library=C.CDLL(str(path))
    for name,(arguments,result) in SIGNATURES.items():
        fn=getattr(library,"oracle_"+name);fn.argtypes=arguments;fn.restype=result
    library.oracle_mxcsr.argtypes=[];library.oracle_mxcsr.restype=C.c_uint32
    controls=library.oracle_mxcsr() & (0x6000 | 0x8000 | 0x40)
    if controls:
        raise ValueError("hardware oracle requires nearest-even with FTZ/DAZ disabled")
    library.manifest=manifest
    return library

def golden(library):
    rows=[]
    for name,a,b in cases():
        arguments=[a] if b is None else [a,b]
        raw=getattr(library,"oracle_"+name)(*arguments) & MASK
        expected=canonical(raw) if name in ARITHMETIC else raw
        rows.append([name,f"{a:016x}",None if b is None else f"{b:016x}",
                     f"{raw:016x}",f"{expected:016x}"])
    canonical_rows=json.dumps(rows,separators=(",",":")).encode()
    return dict(schema="pipecat.float64.hardware-golden.v1",
                source_sha256=sha(SOURCE.read_bytes()),
                builder_sha256=sha(Path(__file__).read_bytes()),
                rust_release=RUST_RELEASE,oracle=library.manifest,
                nan_policy="arithmetic results canonicalized to positive quiet 0x7ff8000000000000",
                hardware_control_bits=library.oracle_mxcsr() & (0x6000 | 0x8000 | 0x40),
                row_count=len(rows),rows_sha256=sha(canonical_rows),rows=rows)

def build(destination, rustc):
    if (platform.system(),platform.machine()) != ("Linux","x86_64"):
        raise ValueError("oracle currently qualifies Linux x86-64")
    output=Path(destination).absolute()
    if output.exists() or output.is_symlink():
        raise ValueError("oracle output must be a new directory")
    compiler=Path(rustc).resolve(strict=True)
    version=subprocess.run([str(compiler),"-vV"],check=True,capture_output=True,text=True,timeout=20).stdout
    if "release: "+RUST_RELEASE+"\n" not in version:
        raise ValueError("reproducible oracle requires rustc "+RUST_RELEASE)
    before_source=SOURCE.read_bytes()
    builder_hash=sha(Path(__file__).read_bytes())
    compiler_hash=sha(compiler.read_bytes())
    output.mkdir(parents=True,mode=0o700)
    local=output/SOURCE.name;local.write_bytes(before_source)
    target=output/"libfloat64_ops_oracle.so"
    command=[str(compiler),"--edition=2021","--crate-name","pipecat_float64_oracle",
             "--crate-type=cdylib","-C","opt-level=2","-C","panic=abort",
             "-C","target-cpu=x86-64",str(local),"-o",str(target)]
    result=subprocess.run(command,capture_output=True,text=True,timeout=120)
    (output/"rustc.stdout.log").write_text(result.stdout)
    (output/"rustc.stderr.log").write_text(result.stderr)
    if result.returncode:
        raise ValueError("oracle build failed: "+result.stderr)
    if SOURCE.read_bytes()!=before_source or sha(Path(__file__).read_bytes())!=builder_hash:
        raise ValueError("oracle source/builder changed during build")
    if sha(compiler.read_bytes())!=compiler_hash:
        raise ValueError("oracle compiler changed during build")
    report=dict(schema="pipecat.float64.hardware-oracle-build.v1",
                source_sha256=sha(before_source),builder_sha256=builder_hash,
                rust_release=RUST_RELEASE,rustc=str(compiler),rustc_sha256=compiler_hash,
                rustc_verbose_version=version,command=command,
                artifact_sha256=sha(target.read_bytes()),
                role="test-only independent Rust/hardware oracle",
                production_dependency=False)
    target.with_suffix(".json").write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
    return target

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc",type=Path,default=os.environ.get("PIPECAT_RUSTC"))
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--golden",type=Path,help="explicitly write newly observed golden controls")
    args=parser.parse_args()
    if args.rustc is None:parser.error("supply --rustc or PIPECAT_RUSTC")
    target=build(args.output,args.rustc)
    if args.golden:
        record=golden(load(target))
        args.golden.parent.mkdir(parents=True,exist_ok=True)
        args.golden.write_text(json.dumps(record,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(oracle=str(target),golden=None if args.golden is None else str(args.golden))))
    return 0

if __name__=="__main__":
    try:raise SystemExit(main())
    except (OSError,ValueError,subprocess.SubprocessError) as error:
        print("float64 oracle refused: "+str(error),file=sys.stderr)
        raise SystemExit(1)

