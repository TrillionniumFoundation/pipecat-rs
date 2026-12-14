#!/usr/bin/env python3
"""Build an original-Rust oracle for the complete ordered-start HIA profile.

Uses the frozen Wake builder to independently rebuild all Cargo.lock-pinned
regex dependencies and its exact original start-strategy prefix. No HIA source
is compiled or linked by this tool, and no checked-in native artifact is used.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc", default=shutil.which("rustc"))
    parser.add_argument("--sources", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--fetch", action="store_true")
    args = parser.parse_args()
    if not args.rustc:
        parser.error("--rustc is required")
    output = args.output.resolve()
    if output.exists() and any(output.iterdir()):
        parser.error("output must be new or empty")
    output.mkdir(parents=True, exist_ok=True)
    dependencies = output / "dependencies"
    commands = []

    def run(command, env=None):
        command = list(map(str, command))
        commands.append(command)
        subprocess.run(command, env=env, check=True, timeout=600)

    run([sys.executable, "-I", "-B", HERE / "build_wake_oracle.py", "--rustc", args.rustc,
         "--sources", args.sources, "--output", dependencies] + (["--fetch"] if args.fetch else []))
    dependency_receipt = json.loads((dependencies / "receipt.json").read_text())
    extracted = dependencies / "original_start_strategies.rs"
    artifact = output / "libstart_full_oracle.so"
    rustc = str(Path(args.rustc).resolve())
    adapter = HERE / "start_full_oracle.rs"
    run([rustc, "--edition=2021", "--crate-type=cdylib", "-C", "opt-level=2", adapter,
         "-L", "dependency=" + str(dependencies), "--extern", "regex=" + str(dependencies / "libregex.rlib"),
         "-o", artifact], dict(os.environ, PIPECAT_START_FULL_SOURCE=str(extracted)))
    receipt = dict(schema="pipecat.hia.start_full_oracle.v1", dependencies=dependency_receipt,
                   original_source_sha256=dependency_receipt["original_source_sha256"],
                   cargo_lock_sha256=dependency_receipt["cargo_lock_sha256"],
                   extracted_prefix_sha256=digest(extracted), adapter_sha256=digest(adapter),
                   builder_sha256=digest(__file__), artifact_sha256=digest(artifact), commands=commands,
                   dependency_artifacts={p.name: digest(p) for p in sorted(dependencies.glob("*.rlib"))},
                   source_transform=dependency_receipt["source_transform"])
    (output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({"artifact": str(artifact), "receipt": str(output / "receipt.json")}))


if __name__ == "__main__":
    main()
