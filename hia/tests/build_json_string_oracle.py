#!/usr/bin/env python3
"""Link a test-only string oracle to an existing pinned serde_json oracle build.

First run build_serde_json_oracle.py; this helper neither downloads sources nor
changes that build. It records the exact input rlib hashes and its new bridge.
"""
from __future__ import annotations

import argparse
import hashlib
import json
from pathlib import Path
import shutil
import subprocess
import sys

from build_serde_json_oracle import PINS

HERE = Path(__file__).resolve().parent


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def validate_profile(profile):
    for name, pin in PINS.items():
        for key in ("version", "commit", "features", "dependencies"):
            if profile.get("crates", {}).get(name, {}).get(key) != pin[key]:
                raise RuntimeError("serde source/feature mismatch: " + name + " " + key)
    if (profile.get("default_std_profile") is not True or profile.get("float_roundtrip") is not False
            or profile.get("arbitrary_precision") is not False):
        raise RuntimeError("serde profile mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc", default=shutil.which("rustc"))
    parser.add_argument("--serde-build", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    if not args.rustc:
        parser.error("--rustc is required when rustc is absent from PATH")
    base = args.serde_build.resolve()
    receipt_path = base / "serde-json-oracle.build.json"
    receipt = json.loads(receipt_path.read_text())
    if receipt.get("schema") != "pipecat.hia.serde-oracle-build.v1" or not receipt.get("test_only"):
        raise RuntimeError("invalid base serde oracle receipt")
    if receipt["shared_sha256"] != digest(base / "libserde_json_oracle.so"):
        raise RuntimeError("base serde artifact hash mismatch")
    if receipt["bridge_sha256"] != digest(HERE / "serde_json_oracle.rs"):
        raise RuntimeError("base serde bridge hash mismatch")
    validate_profile(receipt)
    rustc = str(Path(args.rustc).resolve())
    version = subprocess.check_output([rustc, "--version"], text=True).strip()
    if version != receipt["rustc"]:
        raise RuntimeError("use the same Rust compiler as the pinned base build")
    output = args.output.resolve()
    if output.exists() and any(output.iterdir()):
        parser.error("--output must be new or empty")
    output.mkdir(parents=True, exist_ok=True)
    artifact = output / "libjson_string_oracle.so"
    rlibs = {name: digest(base / ("lib" + name + ".rlib")) for name in PINS}
    command = [rustc, "--edition=2021", "--crate-type=cdylib", "-C", "opt-level=2", str(HERE / "json_string_oracle.rs"),
               "--extern", "serde_json=" + str(base / "libserde_json.rlib"), "-L", "dependency=" + str(base),
               "-o", str(artifact)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=300)
    if result.returncode:
        raise RuntimeError(result.stderr or result.stdout)
    if rlibs != {name: digest(base / ("lib" + name + ".rlib")) for name in PINS}:
        raise RuntimeError("base rlibs changed during string oracle compilation")
    profile = {key: receipt[key] for key in ("default_std_profile", "float_roundtrip", "arbitrary_precision")}
    profile["crates"] = {name: {key: crate[key] for key in ("version", "commit", "features", "dependencies")}
                         for name, crate in receipt["crates"].items()}
    built = dict(schema="pipecat.hia.json-string-oracle-build.v1", serde_profile=profile,
                 serde_receipt_sha256=digest(receipt_path), input_rlibs_sha256=rlibs,
                 bridge_sha256=digest(HERE / "json_string_oracle.rs"), shared_sha256=digest(artifact),
                 rustc=version, command=command, test_only=True)
    (output / "json-string-oracle.build.json").write_text(json.dumps(built, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "PASS", "artifact": str(artifact), "shared_sha256": built["shared_sha256"]}))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
