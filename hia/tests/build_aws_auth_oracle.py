#!/usr/bin/env python3
"""Build exact original auth components with the repository-pinned chrono."""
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
RANGES = [
    ("/// Explicit application-owned credentials.", "/// Signed URLs contain"),
    ("pub fn region(value:", "pub fn domain("),
    ("pub fn domain(", "pub fn endpoint("),
    ("fn date(value:", "pub fn now("),
    ("fn encode(value:", "pub fn presign("),
    ("fn region_validate_service(", "/// RFC3986 component encoding."),
    ("/// RFC3986 component encoding.", "#[cfg(test)]"),
]

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--cargo", default=shutil.which("cargo"))
    parser.add_argument("--rustc", default=shutil.which("rustc"))
    args = parser.parse_args()
    if not args.cargo or not args.rustc:
        parser.error("--cargo and --rustc are required when absent from PATH")
    output = args.output.resolve()
    if output.exists(): parser.error("--output must be new")
    source = ROOT / "rust/crates/pipecat-aws-common/src/auth.rs"
    source_lock = ROOT / "rust/Cargo.lock"
    bridge = HERE / "aws_auth_oracle.rs"
    raw = source.read_text()
    segments, chosen = [], []
    for start, stop in RANGES:
        if raw.count(start) != 1: raise ValueError("ambiguous original source anchor: " + start)
        a = raw.index(start); b = raw.index(stop, a + len(start))
        text = raw[a:b]
        chosen.append(text)
        segments.append(dict(start=len(raw[:a].encode()), end=len(raw[:b].encode()),
                             sha256=hashlib.sha256(text.encode()).hexdigest()))
    # Preserve the exact query formatting statement inside presign(), before signing.
    a = raw.index("    let query = params\n")
    b = raw.index('    let canonical = format!(', a)
    query = raw[a:b]
    chosen.append("fn query_text(params: &std::collections::BTreeMap<String, String>) -> String {\n"
                  + query + "\nquery\n}\n")
    segments.append(dict(start=len(raw[:a].encode()), end=len(raw[:b].encode()),
                         sha256=hashlib.sha256(query.encode()).hexdigest()))
    original_packages = tomllib.loads(source_lock.read_text())["package"]
    original = {(p["name"], p["version"]): p for p in original_packages if "checksum" in p}
    chrono = [p for p in original_packages if p["name"] == "chrono"]
    if len(chrono) != 1: raise ValueError("one pinned chrono version required")
    before = {str(p): digest(p) for p in (source, source_lock, bridge)}
    output.mkdir(parents=True); (output / "src").mkdir()
    extracted = "\n".join(chosen)
    (output / "src/original_auth_components.rs").write_text(extracted)
    shutil.copyfile(bridge, output / "src/auth_bridge.rs")
    (output / "src/lib.rs").write_text(
        "#[derive(Debug)]\npub enum AwsError { Invalid(&'static str) }\n"
        'mod original {\nuse crate::AwsError;\nuse std::fmt;\n'
        'include!("original_auth_components.rs");\ninclude!("auth_bridge.rs");\n}\n')
    (output / "Cargo.toml").write_text(
        '[package]\nname="aws-auth-oracle"\nversion="0.0.0"\nedition="2021"\n'
        '[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'
        f'chrono={{version="={chrono[0]["version"]}",default-features=false,features=["clock"]}}\n')
    # Cargo reuses the original resolved versions while changing only the root package.
    shutil.copyfile(source_lock, output / "Cargo.lock")
    cargo, rustc = str(Path(args.cargo).resolve()), str(Path(args.rustc).resolve())
    env = dict(os.environ, RUSTC=rustc, CARGO_TARGET_DIR=str(output / "target"))
    command = [cargo, "build", "--release", "--offline"]
    result = subprocess.run(command, cwd=output, env=env, capture_output=True, text=True, timeout=240)
    if result.returncode: raise RuntimeError(result.stderr or result.stdout)
    dependencies = []
    for package in tomllib.loads((output / "Cargo.lock").read_text())["package"]:
        if package["name"] == "aws-auth-oracle": continue
        pin = original.get((package["name"], package["version"]))
        if pin is None or any(package.get(k) != pin.get(k) for k in ("source", "checksum")):
            raise ValueError("oracle dependency does not match original lock: " + repr(package))
        dependencies.append(package)
    if before != {str(p): digest(p) for p in (source, source_lock, bridge)}:
        raise ValueError("source changed during oracle build")
    artifact = output / "libaws_auth_oracle.so"
    shutil.copyfile(output / "target/release/libaws_auth_oracle.so", artifact)
    receipt = dict(schema="pipecat.hia.aws-auth-oracle-build.v1", test_only=True,
        source_sha256=digest(source), source_lock_sha256=digest(source_lock),
        extracted_segments=segments, extracted_sha256=digest(output / "src/original_auth_components.rs"),
        bridge_sha256=digest(bridge), artifact_sha256=digest(artifact),
        dependencies=dependencies, chrono_features=["clock"], chrono_default_features=False,
        rustc=subprocess.check_output([rustc, "--version"], text=True).strip(),
        cargo=subprocess.check_output([cargo, "--version"], text=True).strip(),
        command=command, build_stdout=result.stdout, build_stderr=result.stderr)
    (output / "aws-auth-oracle.build.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "PASS", "artifact": str(artifact), "artifact_sha256": digest(artifact),
                      "rustc": receipt["rustc"], "chrono": chrono[0]["version"]}))

if __name__ == "__main__":
    main()
