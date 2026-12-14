#!/usr/bin/env python3
"""Build a test-only oracle from the complete original PCM, stream and resampler."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
ADAPTER = HERE / "sinc_oracle.rs"
SOURCES = ["rust/crates/pipecat-audio/src/" + name + ".rs"
           for name in ("pcm", "stream", "resample", "lib")]
RELEASE = "1.98.0"
SIGNATURES = {
    "admission": ([C.c_uint32, C.c_uint32, C.c_uint16], C.c_uint32),
    "new": ([C.c_uint32, C.c_uint32, C.c_uint16], C.c_void_p),
    "drop": ([C.c_void_p], None),
    "process": ([C.c_void_p, C.c_void_p, C.c_size_t, C.c_void_p, C.c_size_t], C.c_uint32),
    "flush": ([C.c_void_p, C.c_void_p, C.c_size_t], C.c_uint32),
    "reset": ([C.c_void_p], None),
    "snapshot": ([C.c_void_p, C.c_void_p, C.c_size_t], C.c_uint32),
    "sin": ([C.c_uint64], C.c_uint64),
    "cos": ([C.c_uint64], C.c_uint64),
    "round": ([C.c_uint64], C.c_int16),
}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def source_hashes():
    return {path: digest(ROOT / path) for path in SOURCES}


def load(path):
    path = Path(path).resolve(strict=True)
    receipt = json.loads((path.parent / "receipt.json").read_text())
    if (receipt.get("schema") != "pipecat.hia.sinc-original-oracle.v1"
        or receipt.get("original_sources") != source_hashes()
        or receipt.get("adapter_sha256") != digest(ADAPTER)
        or receipt.get("builder_sha256") != digest(__file__)
        or receipt.get("artifact_sha256") != digest(path)
        or receipt.get("rust_release") != RELEASE):
        raise ValueError("sinc oracle is not bound to the current original sources/adapter/compiler profile")
    library = C.CDLL(str(path))
    for name, (arguments, result) in SIGNATURES.items():
        function = getattr(library, "oracle_sinc_" + name)
        function.argtypes, function.restype = arguments, result
    library.receipt = receipt
    return library


def build(output, rustc):
    output = Path(output).absolute()
    if output.exists():
        raise ValueError("oracle output must be a new directory")
    compiler = Path(rustc).resolve(strict=True)
    version = subprocess.run([str(compiler), "-vV"], check=True, capture_output=True, text=True, timeout=20).stdout
    if "release: " + RELEASE + "\n" not in version:
        raise ValueError("oracle requires Rust " + RELEASE)
    originals, adapter_hash, builder_hash = source_hashes(), digest(ADAPTER), digest(__file__)
    compiler_hash = digest(compiler)
    output.mkdir(parents=True, mode=0o700)
    env = dict(os.environ)
    extracted = {}
    for name in ("pcm", "stream", "resample"):
        source = ROOT / ("rust/crates/pipecat-audio/src/" + name + ".rs")
        destination = output / ("original_" + name + ".rs")
        text = source.read_text()
        transformed = "\n".join("//" + line[3:] if line.startswith("//!") else line
                                for line in text.split("\n"))
        destination.write_text(transformed)
        env["PIPECAT_SINC_" + name.upper()] = str(destination)
        extracted[name] = digest(destination)
    local = output / ADAPTER.name
    local.write_bytes(ADAPTER.read_bytes())
    artifact = output / "libsinc_oracle.so"
    command = [str(compiler), "--edition=2021", "--crate-name", "pipecat_sinc_original",
               "--crate-type=cdylib", "-C", "opt-level=2", "-C", "panic=abort",
               "-C", "target-cpu=x86-64", str(local), "-o", str(artifact)]
    result = subprocess.run(command, env=env, capture_output=True, text=True, timeout=120)
    (output / "rustc.stdout.log").write_text(result.stdout)
    (output / "rustc.stderr.log").write_text(result.stderr)
    if result.returncode:
        raise ValueError("original sinc oracle build failed: " + result.stderr)
    if (source_hashes() != originals or digest(ADAPTER) != adapter_hash
        or digest(__file__) != builder_hash or digest(compiler) != compiler_hash):
        raise ValueError("oracle inputs changed during compilation")
    receipt = dict(schema="pipecat.hia.sinc-original-oracle.v1",
                   original_sources=originals, extracted_sources=extracted,
                   adapter_sha256=adapter_hash, builder_sha256=builder_hash,
                   artifact_sha256=digest(artifact), rust_release=RELEASE,
                   rustc_sha256=compiler_hash, rustc_verbose_version=version,
                   command=command, production_dependency=False,
                   source_transform="Complete original PCM, stream and resample modules; module doc comments changed to ordinary comments",
                   adapter_role="AudioError type shell, observation accessors and C transport only; process/flush clone for adapter output-capacity atomicity")
    (output / "receipt.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    return artifact


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps({"oracle": str(build(args.output, args.rustc))}))


if __name__ == "__main__":
    main()

