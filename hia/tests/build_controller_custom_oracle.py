#!/usr/bin/env python3
"""Compile actual original controller, start, and stop sources for test observations."""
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
    starts = dependencies / "original_start_strategies.rs"
    environment = dict(os.environ, PIPECAT_CC_START_SOURCE=str(starts))
    sources = {"rust/crates/pipecat-turns/src/strategies.rs": dependency_receipt["original_source_sha256"]}
    excerpts = {"strategies.rs": digest(starts)}
    for name, variable in [("controller", "PIPECAT_CC_CONTROLLER_SOURCE"), ("stop", "PIPECAT_CC_STOP_SOURCE")]:
        original = ROOT / ("rust/crates/pipecat-turns/src/" + name + ".rs")
        extracted = output / ("original_" + name + ".rs")
        extracted.write_text(original.read_text().replace("//!", "//", 1))
        environment[variable] = str(extracted)
        sources[str(original.relative_to(ROOT))] = digest(original)
        excerpts[name + ".rs"] = digest(extracted)
    artifact = output / "libcontroller_custom_oracle.so"
    adapter = HERE / "controller_custom_oracle.rs"
    run([str(Path(args.rustc).resolve()), "--edition=2021", "--crate-type=cdylib", "-C", "opt-level=2", adapter,
         "-L", "dependency=" + str(dependencies), "--extern", "regex=" + str(dependencies / "libregex.rlib"),
         "-o", artifact], environment)
    receipt = dict(schema="pipecat.hia.controller_custom_oracle.v1", dependencies=dependency_receipt,
                   original_sources=sources, extracted_sources=excerpts,
                   cargo_lock_sha256=dependency_receipt["cargo_lock_sha256"],
                   adapter_sha256=digest(adapter), builder_sha256=digest(__file__),
                   artifact_sha256=digest(artifact), commands=commands,
                   dependency_artifacts={p.name: digest(p) for p in sorted(dependencies.glob("*.rlib"))},
                   source_transform="Exact start prefix and complete original controller/stop sources; leading module doc comments changed to ordinary comments",
                   wall_clock_profile="Original VAD timestamp zero selects deterministic zero delivery delay; nonzero host delivery-delay adaptation is checked separately")
    (output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({"artifact": str(artifact), "receipt": str(output / "receipt.json")}))


if __name__ == "__main__":
    main()
