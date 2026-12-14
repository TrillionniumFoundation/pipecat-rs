#!/usr/bin/env python3
"""Retain source-bound chrono observations from the actual original Rust oracle."""
from __future__ import annotations
import argparse
import ctypes as C
import json
from pathlib import Path
from test_aws_auth_native import CHRONO_PROFILES, HIA_ROOT, digest, observe_chrono

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.output.exists(): parser.error("--output must be new")
    artifact = args.oracle.resolve()
    receipt_path = artifact.with_name("aws-auth-oracle.build.json")
    receipt = json.loads(receipt_path.read_text())
    original = HIA_ROOT.parent / "rust/crates/pipecat-aws-common/src/auth.rs"
    lock = HIA_ROOT.parent / "rust/Cargo.lock"
    bridge = Path(__file__).with_name("aws_auth_oracle.rs")
    if (receipt.get("schema") != "pipecat.hia.aws-auth-oracle-build.v1"
            or receipt.get("test_only") is not True
            or receipt["source_sha256"] != digest(original)
            or receipt["source_lock_sha256"] != digest(lock)
            or receipt["bridge_sha256"] != digest(bridge)
            or receipt["artifact_sha256"] != digest(artifact)):
        raise ValueError("original oracle receipt mismatch")
    lib = C.CDLL(str(artifact))
    function = lib.aws_auth_oracle_date
    function.argtypes, function.restype = [C.c_void_p, C.c_uint64], C.c_uint32
    profiles = {name: observe_chrono(function, name) for name in CHRONO_PROFILES}
    report = dict(schema="pipecat.hia.aws-auth-original.v1",
                  source_sha256=digest(original), source_lock_sha256=digest(lock),
                  bridge_sha256=digest(bridge), oracle_artifact_sha256=digest(artifact),
                  oracle_receipt_sha256=digest(receipt_path), rustc=receipt["rustc"],
                  chrono=next(p for p in receipt["dependencies"] if p["name"] == "chrono"),
                  chrono_features=receipt["chrono_features"],
                  chrono_default_features=receipt["chrono_default_features"],
                  profiles=profiles, producer="actual_original_rust_chrono")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "PASS", "cases": sum(p["count"] for p in profiles.values()),
                      "profiles": profiles, "output": str(args.output)}, sort_keys=True))

if __name__ == "__main__":
    main()
