#!/usr/bin/env python3
"""Build the original synchronous start-strategy prefix with pinned regex crates.

This is a test-only oracle. Production HIA modules never link these libraries.
Sources are unchanged Git checkouts at Cargo.lock-matching release commits;
network fetches occur only when explicitly requested with --fetch.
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
PINS = {
    "memchr": ("2.8.3", "https://github.com/BurntSushi/memchr.git",
               "5fdb40c054e1fff359a2f7bdf7f87a13b34b465d", ""),
    "aho-corasick": ("1.1.5", "https://github.com/BurntSushi/aho-corasick.git",
                     "5178060ce73d91938f8582d0360e3be031380440", ""),
    "regex-syntax": ("0.8.11", "https://github.com/rust-lang/regex.git",
                     "140167995737fa11dfe11b8af8b9aa143b790b4e", "regex-syntax"),
    "regex-automata": ("0.4.18", "https://github.com/rust-lang/regex.git",
                       "e6ad938198e68339a593f85d228f2d44cb54718f", "regex-automata"),
    "regex": ("1.13.1", "https://github.com/rust-lang/regex.git",
              "2b527599eb9eea0dcc288c704584f242f26a5c61", ""),
}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def feature_closure(manifests):
    selected = {"regex": {"default"}}
    changed = True

    def activate(name, features=()):
        nonlocal changed
        if name not in selected:
            selected[name] = set()
            changed = True
        new = set(features) - selected[name]
        if new:
            selected[name].update(new)
            changed = True

    while changed:
        changed = False
        for name, features in list(selected.items()):
            manifest = manifests[name]
            dependencies = manifest.get("dependencies", {})
            for dep, declaration in dependencies.items():
                options = {} if isinstance(declaration, str) else declaration
                if not options.get("optional", False) or dep in selected:
                    requested = list(options.get("features", []))
                    if options.get("default-features", True):
                        requested.append("default")
                    activate(dep, requested)
            for feature in list(features):
                for value in manifest.get("features", {}).get(feature, []):
                    if value.startswith("dep:"):
                        activate(value[4:])
                    elif "/" in value:
                        dep, subfeature = value.split("/", 1)
                        weak = dep.endswith("?")
                        dep = dep.rstrip("?")
                        if not weak or dep in selected:
                            activate(dep, [subfeature])
                    else:
                        activate(name, [value])
    if set(selected) != set(PINS):
        raise ValueError("unexpected enabled dependency closure: " + repr(selected))
    return {name: sorted(features) for name, features in selected.items()}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc", default=shutil.which("rustc"))
    parser.add_argument("--sources", type=Path, required=True,
                        help="parent of NAME-oracle-src checkouts")
    parser.add_argument("--output", type=Path, required=True, help="new or empty output directory")
    parser.add_argument("--fetch", action="store_true")
    args = parser.parse_args()
    if not args.rustc:
        parser.error("--rustc is required")
    rustc = str(Path(args.rustc).resolve())
    output = args.output.resolve()
    if output.exists() and any(output.iterdir()):
        parser.error("output must be new or empty")
    output.mkdir(parents=True, exist_ok=True)
    commands = []

    def run(command, env=None, cwd=None):
        command = list(map(str, command))
        commands.append(command)
        result = subprocess.run(command, env=env, cwd=cwd, capture_output=True, text=True, timeout=300)
        if result.returncode:
            raise RuntimeError(repr(command) + "\n" + result.stdout + result.stderr)
        return result.stdout

    lock_path = HERE.parents[1] / "rust/Cargo.lock"
    packages = {(p["name"], p["version"]): p for p in tomllib.loads(lock_path.read_text())["package"]}
    sources, manifests, provenance = {}, {}, {}
    for name, (version, repository, commit, subdir) in PINS.items():
        source = args.sources.resolve() / (name + "-oracle-src")
        if not source.exists():
            if not args.fetch:
                raise RuntimeError("missing source: " + str(source))
            source.mkdir(parents=True)
            run(["git", "init", "--quiet", source])
            run(["git", "-C", source, "remote", "add", "origin", repository])
            run(["git", "-C", source, "fetch", "--quiet", "--depth=1", "origin", commit])
            run(["git", "-C", source, "checkout", "--quiet", "--detach", "FETCH_HEAD"])
        if run(["git", "-C", source, "rev-parse", "HEAD"]).strip() != commit:
            raise RuntimeError("source commit mismatch: " + name)
        if run(["git", "-C", source, "status", "--porcelain"]):
            raise RuntimeError("oracle source checkout is modified: " + name)
        crate = source / subdir
        manifest = tomllib.loads((crate / "Cargo.toml").read_text())
        if manifest["package"]["name"] != name or manifest["package"]["version"] != version:
            raise RuntimeError("crate identity mismatch: " + name)
        if (name, version) not in packages:
            raise RuntimeError("oracle pin no longer matches Cargo.lock: " + name)
        sources[name], manifests[name] = crate, manifest
        provenance[name] = dict(version=version, repository=repository, commit=commit,
                                cargo_lock_checksum=packages[name, version].get("checksum"),
                                manifest_sha256=digest(crate / "Cargo.toml"))
    unicode_data = HERE.parents[1] / "hia/turns/data/unicode16.json"
    size_profile = HERE.parents[1] / "hia/turns/data/regex_size_profile.json"
    for dataset, default_crate in ((unicode_data, "regex-syntax"), (size_profile, None)):
        metadata = json.loads(dataset.read_text())
        for item in metadata["sources"]:
            name = item.get("crate", default_crate)
            if item.get("commit", metadata.get("commit")) != PINS[name][2]:
                raise RuntimeError("native data provenance commit differs from oracle pin")
            source = args.sources.resolve() / (name + "-oracle-src")
            if digest(source / item["path"]) != item["sha256"]:
                raise RuntimeError("native data provenance SHA differs: " + item["path"])
            if run(["git", "-C", source, "rev-parse", "HEAD:" + item["path"]]).strip() != item["git_blob"]:
                raise RuntimeError("native data provenance Git blob differs: " + item["path"])
    features = feature_closure(manifests)
    for name, (version, _, _, _) in PINS.items():
        crate = sources[name]
        crate_output = output / name
        crate_output.mkdir()
        env = dict(os.environ, RUSTC=rustc, OUT_DIR=str(crate_output),
                   CARGO_PKG_VERSION=version, CARGO_PKG_VERSION_PATCH=version.split(".")[2],
                   CARGO_MANIFEST_DIR=str(crate), TARGET="x86_64-unknown-linux-gnu", OPT_LEVEL="2",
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
        crate_name = name.replace("-", "_")
        command = [rustc, "--edition=2021", "--crate-type=rlib", "--crate-name", crate_name,
                   "-C", "opt-level=2", crate / "src/lib.rs", "-L", "dependency=" + str(output),
                   "-o", output / ("lib" + crate_name + ".rlib")]
        for feature in features[name]:
            command += ["--cfg", 'feature="' + feature + '"']
        for dep in manifests[name].get("dependencies", {}):
            if dep in sources:
                target = dep.replace("-", "_")
                command += ["--extern", target + "=" + str(output / ("lib" + target + ".rlib"))]
        run(command + cfg + checks, env, crate)
        provenance[name]["features"] = features[name]
        provenance[name]["rustc_cfg"] = cfg
        print("built", name, version, flush=True)
    original = HERE.parents[1] / "rust/crates/pipecat-turns/src/strategies.rs"
    text = original.read_text()
    marker = "#[derive(Debug, Clone, Copy, PartialEq, Eq)]\npub enum UserMuteStrategy"
    if text.count(marker) != 1:
        raise RuntimeError("original start-strategy prefix boundary changed")
    prefix = text.split(marker, 1)[0].replace("//!", "//", 1)
    extracted = output / "original_start_strategies.rs"
    extracted.write_text(prefix)
    artifact = output / "libwake_oracle.so"
    env = dict(os.environ, PIPECAT_WAKE_SOURCE=str(extracted))
    run([rustc, "--edition=2021", "--crate-type=cdylib", "-C", "opt-level=2",
         HERE / "wake_oracle.rs", "-L", "dependency=" + str(output),
         "--extern", "regex=" + str(output / "libregex.rlib"),
         "--extern", "regex_syntax=" + str(output / "libregex_syntax.rlib"),
         "--extern", "regex_automata=" + str(output / "libregex_automata.rlib"),
         "-o", artifact], env)
    receipt = dict(schema="pipecat.hia.wake_oracle.v1", crates=provenance,
                   rustc=run([rustc, "--version", "--verbose"]),
                   original_source_sha256=digest(original), extracted_prefix_sha256=digest(extracted),
                   adapter_sha256=digest(HERE / "wake_oracle.rs"), artifact_sha256=digest(artifact),
                   unicode_data_sha256=digest(unicode_data), regex_size_profile_sha256=digest(size_profile),
                   cargo_lock_sha256=digest(lock_path), commands=commands,
                   source_transform="Exact start-strategy prefix; leading module doc comment changed to ordinary comment")
    (output / "receipt.json").write_text(json.dumps(receipt, indent=2) + "\n")
    print(json.dumps({"artifact": str(artifact), "receipt": str(output / "receipt.json")}))


if __name__ == "__main__":
    main()
