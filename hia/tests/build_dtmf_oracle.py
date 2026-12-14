#!/usr/bin/env python3
"""Build complete unchanged original DTMF and supporting audio modules for tests."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
ADAPTER = HERE / "dtmf_oracle.rs"
RELEASE = "1.98.0"
MODULES = ("pcm", "stream", "resample", "wav", "dtmf")
SIGNATURES = {
    "parse_char": ([C.c_uint32], C.c_uint32),
    "parse": ([C.c_void_p, C.c_uint64], C.c_uint32),
    "as_char": ([C.c_uint32], C.c_uint32),
    "low_frequency": ([C.c_uint32], C.c_uint32),
    "high_frequency": ([C.c_uint32], C.c_uint32),
    "generated_bytes": ([C.c_uint32,C.c_uint32,C.c_uint32,C.c_uint64,C.c_void_p,C.c_uint64], C.c_uint32),
    "generate": ([C.c_uint32,C.c_uint32,C.c_uint32,C.c_uint64,C.c_void_p,C.c_uint64], C.c_uint32),
    "sin": ([C.c_uint64], C.c_uint64),
}
def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def source_hashes():
    base = ROOT / "rust/crates/pipecat-audio"
    files = [base / "src" / (name + ".rs") for name in (*MODULES, "lib")]
    files.extend(sorted((base / "assets").glob("dtmf-*.wav")))
    if len(files) != len(MODULES) + 1 + 12:
        raise ValueError("the original DTMF asset inventory changed")
    return {str(p.relative_to(ROOT)): digest(p) for p in files}

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = json.loads(path.with_name("dtmf-oracle.build.json").read_text())
    if (receipt.get("schema") != "pipecat.hia.dtmf-original-oracle.v1"
        or receipt.get("original_sources") != source_hashes()
        or receipt.get("adapter_sha256") != digest(ADAPTER)
        or receipt.get("builder_sha256") != digest(__file__)
        or receipt.get("artifact_sha256") != digest(path)
        or receipt.get("rust_release") != RELEASE):
        raise ValueError("DTMF oracle does not match current original sources and builder")
    library = C.CDLL(str(path))
    for name, (arguments, result) in SIGNATURES.items():
        function = getattr(library, "oracle_dtmf_" + name)
        function.argtypes, function.restype = arguments, result
    library.receipt = receipt
    return library

def build(output, rustc):
    output = Path(output).resolve()
    if output.exists(): raise ValueError("--output must be new")
    compiler = Path(rustc).resolve(strict=True)
    version = subprocess.check_output([str(compiler), "-vV"], text=True, timeout=20)
    if "release: " + RELEASE + "\n" not in version:
        raise ValueError("oracle requires Rust " + RELEASE)
    originals, adapter_hash, builder_hash = source_hashes(), digest(ADAPTER), digest(__file__)
    compiler_hash = digest(compiler)
    (output / "src").mkdir(parents=True)
    (output / "assets").mkdir()
    for name in MODULES:
        source = ROOT / "rust/crates/pipecat-audio/src" / (name + ".rs")
        shutil.copyfile(source, output / "src" / source.name)
    for source in sorted((ROOT / "rust/crates/pipecat-audio/assets").glob("dtmf-*.wav")):
        shutil.copyfile(source, output / "assets" / source.name)
    shutil.copyfile(ADAPTER, output / "src/bridge.rs")
    shell = '''#![allow(dead_code, unused_imports)]
#[derive(Debug, Clone, PartialEq)]
pub enum AudioError {
    InvalidSampleRate, InvalidChannels,
    IncompleteFrame { length: usize, frame_bytes: usize },
    EmptyAudio, InvalidParameter(&'static str), SizeOverflow, InvalidKeypadEntry(char),
}
pub type Result<T> = std::result::Result<T,AudioError>;
mod pcm;
pub use pcm::{PcmFormat, decode_pcm16_le, encode_pcm16_le};
mod stream;
pub use stream::PcmStreamDecoder;
mod resample;
pub use resample::resample_pcm16;
mod wav;
pub use wav::read_pcm16_wav;
mod dtmf;
mod bridge;
'''
    (output / "src/lib.rs").write_text(shell)
    artifact = output / "libdtmf_oracle.so"
    command = [str(compiler), "--edition=2021", "--crate-name", "pipecat_dtmf_original",
               "--crate-type=cdylib", "-C", "opt-level=2", "-C", "panic=abort",
               "-C", "target-cpu=x86-64", str(output / "src/lib.rs"), "-o", str(artifact)]
    result = subprocess.run(command, capture_output=True, text=True, timeout=120)
    (output / "rustc.stdout.log").write_text(result.stdout)
    (output / "rustc.stderr.log").write_text(result.stderr)
    if result.returncode: raise ValueError("original DTMF oracle build failed: " + result.stderr)
    if (source_hashes() != originals or digest(ADAPTER) != adapter_hash
        or digest(__file__) != builder_hash or digest(compiler) != compiler_hash):
        raise ValueError("oracle inputs changed during build")
    copied = {str(p.relative_to(output)): digest(p) for p in sorted((output / "src").glob("*.rs"))}
    copied.update({str(p.relative_to(output)): digest(p) for p in sorted((output / "assets").glob("*.wav"))})
    receipt = dict(schema="pipecat.hia.dtmf-original-oracle.v1",
        original_sources=originals, compiled_sources=copied, adapter_sha256=adapter_hash,
        builder_sha256=builder_hash, artifact_sha256=digest(artifact),
        rust_release=RELEASE, rustc_sha256=compiler_hash, rustc_verbose_version=version,
        platform=platform.platform(), libc=list(platform.libc_ver()),
        command=command, production_dependency=False,
        source_transform="None: complete original pcm/stream/resample/wav/dtmf modules and assets copied byte for byte",
        adapter_role="AudioError type shell and C transport; zero-duration original admission for size/profile checks; PCM generated by original generate_dtmf")
    (output / "dtmf-oracle.build.json").write_text(json.dumps(receipt, indent=2, sort_keys=True) + "\n")
    return artifact

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    path = build(args.output, args.rustc)
    print(json.dumps({"status":"PASS", "artifact":str(path), "sha256":digest(path)}))

if __name__ == "__main__":
    main()
