#!/usr/bin/env python3
"""Build a source-pinned, test-only serde_json Value oracle without Cargo.

No network access occurs unless --fetch is supplied. Every crate is compiled
from an unchanged upstream checkout whose commit and manifest version are
checked, and its original build script runs before compilation.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import tomllib


PINS = {
    "itoa": {"version": "1.0.18", "repository": "https://github.com/dtolnay/itoa.git",
             "commit": "af77385d0daf4d0e949e81f2588be2e44f69f086", "features": [], "dependencies": []},
    "memchr": {"version": "2.8.3", "repository": "https://github.com/BurntSushi/memchr.git",
               "commit": "5fdb40c054e1fff359a2f7bdf7f87a13b34b465d", "features": ["std", "alloc"], "dependencies": []},
    "zmij": {"version": "1.0.23", "repository": "https://github.com/dtolnay/zmij.git",
             "commit": "7b7cc48b58028e8af7be87e94c0c1c8936f1a57c", "features": [], "dependencies": []},
    "serde_core": {"version": "1.0.229", "repository": "https://github.com/serde-rs/serde.git",
                   "commit": "7fc3b4c30c94f73a96ebd1553f2b090d928fc3a8", "subdirectory": "serde_core",
                   "features": ["std"], "dependencies": []},
    "serde_json": {"version": "1.0.151", "repository": "https://github.com/serde-rs/json.git",
                   "commit": "de8500740cdcabffb9734f503e4889def823cf10", "features": ["default", "std"],
                   "dependencies": ["itoa", "memchr", "zmij", "serde_core"]},
}
HERE = Path(__file__).resolve().parent


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc", default=shutil.which("rustc"))
    parser.add_argument("--sources", type=Path, help="directory containing one checkout per crate name")
    parser.add_argument("--source", action="append", default=[], metavar="NAME=PATH",
                        help="override an upstream checkout root; serde_core uses the serde repository root")
    parser.add_argument("--output", required=True, type=Path, help="new or empty output directory")
    parser.add_argument("--fetch", action="store_true", help="fetch absent source checkouts at their exact pinned commits")
    args = parser.parse_args()
    if not args.rustc:
        parser.error("--rustc is required when rustc is absent from PATH")
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        parser.error("this oracle recipe is qualified for Linux x86_64")
    output = args.output.resolve()
    if output.exists() and any(output.iterdir()):
        parser.error("--output must be empty; preserve previous oracle provenance separately")
    output.mkdir(parents=True, exist_ok=True)
    overrides = {}
    for value in args.source:
        name, separator, path = value.partition("=")
        if separator != "=" or name not in PINS or not path or name in overrides:
            parser.error("invalid or duplicate --source: " + value)
        overrides[name] = Path(path).resolve()
    if not args.sources and set(overrides) != set(PINS):
        parser.error("provide --sources or an override for every pinned crate")
    rustc = str(Path(args.rustc).resolve())
    commands = []

    def run(command, env=None, cwd=None):
        command = [str(item) for item in command]
        commands.append(command)
        result = subprocess.run(command, cwd=cwd, env=env, text=True, capture_output=True, timeout=300)
        if result.returncode:
            raise RuntimeError("command failed: " + repr(command) + "\n" + result.stderr + result.stdout)
        return result.stdout

    lock_path = HERE.parents[1] / "rust" / "Cargo.lock"
    lock = tomllib.loads(lock_path.read_text())
    packages = {(item["name"], item["version"]): item for item in lock["package"]}
    built = {}
    for name, pin in PINS.items():
        package = packages.get((name, pin["version"]))
        if not package:
            raise RuntimeError("oracle pin no longer matches Rust workspace Cargo.lock: " + name)
        source = overrides.get(name)
        if source is None:
            source = args.sources.resolve() / name
        if not source.exists():
            if not args.fetch:
                raise RuntimeError("source checkout missing (use --fetch explicitly to download): " + str(source))
            source.mkdir(parents=True)
            run(["git", "init", "--quiet", source])
            run(["git", "-C", source, "remote", "add", "origin", pin["repository"]])
            run(["git", "-C", source, "fetch", "--quiet", "--depth=1", "origin", pin["commit"]])
            run(["git", "-C", source, "checkout", "--quiet", "--detach", "FETCH_HEAD"])
        if run(["git", "-C", source, "rev-parse", "HEAD"]).strip() != pin["commit"]:
            raise RuntimeError("source commit mismatch: " + name)
        if run(["git", "-C", source, "status", "--porcelain"]):
            raise RuntimeError("oracle requires an unchanged upstream checkout: " + name)
        crate = source / pin.get("subdirectory", "")
        manifest = tomllib.loads((crate / "Cargo.toml").read_text())
        if manifest["package"]["name"] != name or manifest["package"]["version"] != pin["version"]:
            raise RuntimeError("source crate identity mismatch: " + name)
        crate_output = output / name
        crate_output.mkdir()
        env = dict(os.environ, RUSTC=rustc, OUT_DIR=str(crate_output),
                   CARGO_PKG_VERSION_PATCH=pin["version"].split(".")[2],
                   TARGET="x86_64-unknown-linux-gnu", OPT_LEVEL="2",
                   CARGO_CFG_TARGET_ARCH="x86_64", CARGO_CFG_TARGET_POINTER_WIDTH="64")
        cfg, checks = [], []
        if (crate / "build.rs").is_file():
            script = crate_output / "build-script"
            run([rustc, "--edition=2021", crate / "build.rs", "-o", script], env, crate)
            directives = run([script], env, crate)
            (crate_output / "build-output.txt").write_text(directives)
            for line in directives.splitlines():
                if line.startswith("cargo:rustc-cfg="):
                    cfg += ["--cfg", line.partition("=")[2]]
                elif line.startswith("cargo:rustc-check-cfg="):
                    checks += ["--check-cfg", line.partition("=")[2]]
        command = [rustc, "--crate-name", name, "--edition=2021", "--crate-type=rlib", "-C", "opt-level=2",
                   crate / "src/lib.rs", "-o", output / ("lib" + name + ".rlib"),
                   "-L", "dependency=" + str(output)]
        for feature in pin["features"]:
            command += ["--cfg", 'feature="' + feature + '"']
        for dependency in pin["dependencies"]:
            command += ["--extern", dependency + "=" + str(output / ("lib" + dependency + ".rlib"))]
        run(command + cfg + checks, env, crate)
        if run(["git", "-C", source, "status", "--porcelain"]):
            raise RuntimeError("upstream build modified its source checkout: " + name)
        built[name] = dict(pin, source=str(source), rustc_cfg=cfg,
                           cargo_manifest_sha256=digest(crate / "Cargo.toml"),
                           cargo_lock_checksum=package.get("checksum"))
        print("built", name, pin["version"], flush=True)
    artifact = output / "libserde_json_oracle.so"
    run([rustc, "--edition=2021", "--crate-type=cdylib", "-C", "opt-level=2", HERE / "serde_json_oracle.rs",
         "--extern", "serde_json=" + str(output / "libserde_json.rlib"),
         "-L", "dependency=" + str(output), "-o", artifact])
    receipt = dict(schema="pipecat.hia.serde-oracle-build.v1", crates=built,
                   rustc=run([rustc, "--version"]).strip(), commands=commands,
                   bridge_sha256=digest(HERE / "serde_json_oracle.rs"), shared_sha256=digest(artifact),
                   cargo_lock_sha256=digest(lock_path), test_only=True,
                   default_std_profile=True, float_roundtrip=False, arbitrary_precision=False)
    (output / "serde-json-oracle.build.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "PASS", "artifact": str(artifact), "shared_sha256": receipt["shared_sha256"]}))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (RuntimeError, OSError, subprocess.SubprocessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
