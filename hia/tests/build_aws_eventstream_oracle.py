#!/usr/bin/env python3
"""Build a test-only oracle from unchanged Rust source and Cargo.lock dependencies."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cargo", default=shutil.which("cargo"))
    parser.add_argument("--rustc", default=shutil.which("rustc"))
    args = parser.parse_args()
    if not args.cargo or not args.rustc:
        parser.error("--cargo and --rustc are required when they are not in PATH")
    output = args.output.resolve()
    if output.exists():
        parser.error("--output must be a new directory")
    source = ROOT / "rust/crates/pipecat-aws-common/src/eventstream.rs"
    source_lock = ROOT / "rust/Cargo.lock"
    bridge = HERE / "aws_eventstream_oracle.rs"
    pins = {p["name"]: p for p in tomllib.loads(source_lock.read_text())["package"]
            if p["name"] in ("crc32fast", "cfg-if")}
    if set(pins) != {"crc32fast", "cfg-if"}:
        raise ValueError("exact original crc32fast/cfg-if lock entries required")
    before = {str(p): digest(p) for p in (source, source_lock, bridge)}
    output.mkdir(parents=True)
    (output / "src").mkdir()
    shutil.copyfile(source, output / "src/original_eventstream.rs")
    shutil.copyfile(bridge, output / "src/lib.rs")
    manifest = ('[package]\nname="aws-eventstream-oracle"\nversion="0.0.0"\nedition="2021"\n'
                '[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'
                + ''.join(f'{name}="={pins[name]["version"]}"\n' for name in sorted(pins)))
    (output / "Cargo.toml").write_text(manifest)
    cargo, rustc = str(Path(args.cargo).resolve()), str(Path(args.rustc).resolve())
    env = dict(os.environ, RUSTC=rustc, CARGO_TARGET_DIR=str(output / "target"))
    commands = []
    def run(argv):
        result = subprocess.run(argv, cwd=output, env=env, capture_output=True, text=True, timeout=180)
        commands.append(dict(argv=argv, returncode=result.returncode, stdout=result.stdout, stderr=result.stderr))
        if result.returncode:
            raise RuntimeError(result.stderr or result.stdout)
    run([cargo, "generate-lockfile", "--offline"])
    actual = {p["name"]: p for p in tomllib.loads((output / "Cargo.lock").read_text())["package"]}
    if set(actual) != {"aws-eventstream-oracle", "crc32fast", "cfg-if"}:
        raise ValueError("unexpected oracle dependency graph")
    for name, pin in pins.items():
        for key in ("version", "source", "checksum"):
            if actual[name].get(key) != pin.get(key):
                raise ValueError("oracle dependency differs from original Cargo.lock: " + name + ":" + key)
    run([cargo, "build", "--release", "--locked", "--offline"])
    built = output / "target/release/libaws_eventstream_oracle.so"
    artifact = output / built.name
    shutil.copyfile(built, artifact)
    if before != {str(p): digest(p) for p in (source, source_lock, bridge)}:
        raise ValueError("source changed during oracle build")
    receipt = dict(schema="pipecat.hia.aws-eventstream-oracle-build.v1", test_only=True,
                   source_sha256=digest(source), source_lock_sha256=digest(source_lock),
                   bridge_sha256=digest(bridge), artifact_sha256=digest(artifact),
                   oracle_lock_sha256=digest(output / "Cargo.lock"), dependencies=pins,
                   rustc=subprocess.check_output([rustc, "--version"], text=True).strip(),
                   cargo=subprocess.check_output([cargo, "--version"], text=True).strip(),
                   commands=commands)
    (output / "aws-eventstream-oracle.build.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "PASS", "artifact": str(artifact), "artifact_sha256": digest(artifact)}))

if __name__ == "__main__":
    main()
