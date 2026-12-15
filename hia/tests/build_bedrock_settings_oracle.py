#!/usr/bin/env python3
"""Build the unchanged original Bedrock crate as a source-bound settings oracle.

This test driver never edits production sources or repository fixtures. Its
optional --cases input is NDJSON and its observations stay inside --output.
Each request may omit sparse settings fields: the Rust bridge fills them from
the original LlmSettings::default() before using the original serde types.
Optional request_temperature_bits, settings_temperature_bits, and
settings_top_p_bits are exact u64 IEEE-754 overrides, applied after decoding.
"""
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
ORIGINAL_CRATES = (
    "pipecat-core", "pipecat-services", "pipecat-aws-common", "pipecat-aws-bedrock",
)
PACKAGE = "bedrock-settings-oracle"


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def source_snapshot():
    paths = {ROOT / "rust/Cargo.toml", ROOT / "rust/Cargo.lock"}
    for name in ORIGINAL_CRATES:
        directory = ROOT / "rust/crates" / name
        paths.add(directory / "Cargo.toml")
        paths.update(directory.rglob("*.rs"))
    return [dict(path=path.relative_to(ROOT).as_posix(), sha256=digest(path))
            for path in sorted(paths)]


def tool_version(path):
    return subprocess.check_output([str(path), "--version"], text=True, timeout=30).strip()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True, help="new build/evidence directory")
    parser.add_argument("--cargo", type=Path, required=True)
    parser.add_argument("--rustc", type=Path, required=True)
    parser.add_argument("--cargo-home", type=Path, help="explicit existing offline registry/cache")
    parser.add_argument("--target-cache", type=Path,
                        help="copy an existing target tree; never build inside the original cache")
    parser.add_argument("--cases", type=Path, help="NDJSON cases to execute after building")
    args = parser.parse_args()
    output = args.output.absolute()
    if output.exists() or output.is_symlink():
        parser.error("--output must be new")
    cargo, rustc = args.cargo.resolve(strict=True), args.rustc.resolve(strict=True)
    bridge = HERE / "bedrock_settings_oracle.rs"
    lock = ROOT / "rust/Cargo.lock"
    snapshot, bridge_hash, builder_hash = source_snapshot(), digest(bridge), digest(__file__)
    original_lock = lock.read_bytes()
    pins = {(item["name"], item["version"]): item
            for item in tomllib.loads(original_lock.decode())["package"]}
    serde_versions = [version for name, version in pins if name == "serde_json"]
    if len(serde_versions) != 1:
        raise ValueError("ambiguous original serde_json pin")
    transcript = None
    if args.cases is not None:
        transcript = args.cases.read_bytes()
        lines = transcript.splitlines()
        if not lines or any(not line for line in lines):
            raise ValueError("--cases must contain nonempty NDJSON lines")
        for line in lines:
            if not isinstance(json.loads(line), dict):
                raise ValueError("every oracle case must be an object")
    output.mkdir(parents=True)
    (output / "src").mkdir()
    shutil.copyfile(bridge, output / "src/main.rs")
    (output / "Cargo.lock").write_bytes(original_lock)
    manifest = (f'[package]\nname="{PACKAGE}"\nversion="0.0.0"\n'
                'edition="2021"\n[dependencies]\n')
    for name in ("pipecat-aws-bedrock", "pipecat-core", "pipecat-services"):
        manifest += name + "={path=" + json.dumps(str(ROOT / "rust/crates" / name)) + "}\n"
    manifest += 'serde_json="=' + serde_versions[0] + '"\n'
    (output / "Cargo.toml").write_text(manifest)
    if args.target_cache is not None:
        shutil.copytree(args.target_cache, output / "target", copy_function=shutil.copy2)
    env = dict(os.environ, RUSTC=str(rustc), CARGO_TARGET_DIR=str(output / "target"))
    if args.cargo_home is not None:
        env["CARGO_HOME"] = str(args.cargo_home.resolve(strict=True))
    command = [str(cargo), "build", "--release", "--offline"]
    result = subprocess.run(command, cwd=output, env=env, capture_output=True, timeout=600)
    (output / "build.stdout.log").write_bytes(result.stdout)
    (output / "build.stderr.log").write_bytes(result.stderr)
    if result.returncode:
        raise RuntimeError((result.stderr or result.stdout).decode(errors="replace"))
    dependencies = []
    for item in tomllib.loads((output / "Cargo.lock").read_text())["package"]:
        if item["name"] == PACKAGE:
            continue
        pin = pins.get((item["name"], item["version"]))
        if pin is None or any(item.get(key) != pin.get(key) for key in ("source", "checksum")):
            raise ValueError("dependency drift: " + repr(item))
        dependencies.append(item)
    if (source_snapshot() != snapshot or digest(bridge) != bridge_hash
            or digest(__file__) != builder_hash or lock.read_bytes() != original_lock):
        raise ValueError("original sources or oracle bridge changed during build")
    artifact = output / "target/release" / PACKAGE
    receipt = dict(
        schema="pipecat.hia.bedrock-settings-oracle-build.v1", test_only=True,
        original_complete_crates=True, production_sources_modified=False,
        settings_entry="pipecat_aws_bedrock::BedrockSettings::resolve",
        inject_entry="pipecat_aws_bedrock::BedrockSettings::inject_trailing_user",
        sources=snapshot,
        original_settings_sha256=digest(ROOT / "rust/crates/pipecat-aws-bedrock/src/settings.rs"),
        original_lock_sha256=hashlib.sha256(original_lock).hexdigest(),
        bridge_sha256=bridge_hash, builder_sha256=builder_hash,
        manifest_sha256=digest(output / "Cargo.toml"), resolved_lock_sha256=digest(output / "Cargo.lock"),
        artifact_sha256=digest(artifact), dependencies=dependencies, command=command,
        rustc=tool_version(rustc), cargo=tool_version(cargo), execution=None,
    )
    if transcript is not None:
        result = subprocess.run([str(artifact)], input=transcript, capture_output=True, timeout=180)
        (output / "input.jsonl").write_bytes(transcript)
        (output / "output.jsonl").write_bytes(result.stdout)
        (output / "oracle.stderr.log").write_bytes(result.stderr)
        if result.returncode or result.stderr:
            raise RuntimeError("original oracle failed: " + result.stderr.decode(errors="replace"))
        rows = result.stdout.splitlines()
        if len(rows) != len(transcript.splitlines()):
            raise ValueError("oracle input/output count differs")
        observations = [json.loads(row) for row in rows]
        if any("input_error" in row for row in observations):
            raise ValueError("oracle adapter rejected a case; inspect output.jsonl")
        receipt["execution"] = dict(
            cases=len(rows), input_sha256=hashlib.sha256(transcript).hexdigest(),
            output_sha256=hashlib.sha256(result.stdout).hexdigest(),
            successful_settings=sum(row.get("ok") is True for row in observations),
            original_errors=sum(row.get("ok") is False for row in observations),
            adapter_errors=0,
        )
        if (source_snapshot() != snapshot or digest(bridge) != bridge_hash
                or digest(artifact) != receipt["artifact_sha256"]):
            raise ValueError("oracle sources or executable changed during execution")
    receipt_path = output / "bedrock-settings-oracle.build.json"
    receipt_path.write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps(dict(status="EXECUTED" if transcript is not None else "BUILT",
                          artifact=str(artifact), receipt=str(receipt_path),
                          execution=receipt["execution"]), sort_keys=True))


if __name__ == "__main__":
    main()
