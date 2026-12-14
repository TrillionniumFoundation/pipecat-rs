#!/usr/bin/env python3
"""Build the exact original exp_smoothing function and retain native observations."""
import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
import shutil
import struct
import subprocess
from smoothing_cases import cases, canonical

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]

def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--rustc", default=shutil.which("rustc"))
    p.add_argument("--fixture", type=Path)
    args = p.parse_args()
    if not args.rustc: p.error("--rustc is required")
    if args.output.exists(): p.error("--output must be new")
    source = ROOT / "rust/crates/pipecat-audio/src/pcm.rs"
    bridge = HERE / "smoothing_oracle.rs"
    case_file = HERE / "smoothing_cases.py"
    raw = source.read_text()
    anchor = "pub fn exp_smoothing("
    if raw.count(anchor) != 1: raise ValueError("ambiguous original function")
    start = raw.index(anchor)
    opening = raw.index("{", start)
    stop = raw.index("}", opening) + 1
    extracted = raw[start:stop]
    if extracted.count("{") != 1: raise ValueError("original function shape changed")
    rustc = str(Path(args.rustc).resolve(strict=True))
    version = subprocess.check_output([rustc, "-vV"], text=True)
    if "release: 1.98.0\n" not in version: raise ValueError("oracle requires pinned Rust 1.98.0")
    watched = [source, bridge, case_file, Path(__file__)]
    before = {str(x): sha(x) for x in watched}
    args.output.mkdir(parents=True)
    (args.output / "original_smoothing.rs").write_text(extracted)
    shutil.copyfile(bridge, args.output / bridge.name)
    artifact = args.output / "libsmoothing_oracle.so"
    command = [rustc, "--edition=2021", "--crate-name", "smoothing_oracle", "--crate-type=cdylib",
               "-C", "opt-level=2", "-C", "panic=abort", "-C", "target-cpu=x86-64",
               str(args.output / bridge.name), "-o", str(artifact)]
    subprocess.run(command, check=True, capture_output=True, text=True, timeout=120)
    lib = C.CDLL(str(artifact))
    lib.original_exp_smoothing.argtypes = [C.c_uint64] * 3
    lib.original_exp_smoothing.restype = C.c_uint64
    lib.original_smoothing_control_bits.restype = C.c_uint32
    controls = lib.original_smoothing_control_bits()
    if controls: raise ValueError("hardware oracle requires nearest-even and no FTZ/DAZ")
    inputs, outputs, count = hashlib.sha256(), hashlib.sha256(), 0
    for triple in cases():
        inputs.update(struct.pack("<3Q", *triple))
        outputs.update(struct.pack("<Q", canonical(lib.original_exp_smoothing(*triple))))
        count += 1
    if before != {str(x): sha(x) for x in watched}: raise ValueError("oracle inputs changed")
    receipt = dict(schema="pipecat.hia.smoothing-oracle.v1", test_only=True,
        source_sha256=sha(source), bridge_sha256=sha(bridge), cases_sha256=sha(case_file),
        builder_sha256=sha(Path(__file__)), extracted_sha256=hashlib.sha256(extracted.encode()).hexdigest(),
        artifact_sha256=sha(artifact), rustc_version=version, command=command,
        control_bits=controls, observations=count, inputs_sha256=inputs.hexdigest(),
        canonical_results_sha256=outputs.hexdigest(),
        nan_policy="all arithmetic NaNs normalized to positive quiet 0x7ff8000000000000")
    artifact.with_suffix(".json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    if args.fixture:
        fixture = {k: v for k, v in receipt.items() if k not in ("artifact_sha256", "command")}
        fixture["schema"] = "pipecat.hia.smoothing-original.v1"
        args.fixture.parent.mkdir(parents=True, exist_ok=True)
        args.fixture.write_text(json.dumps(fixture, indent=2, sort_keys=True) + "\n")
    print(json.dumps(dict(status="PASS", observations=count, canonical_results_sha256=outputs.hexdigest())))
if __name__ == "__main__":
    main()
