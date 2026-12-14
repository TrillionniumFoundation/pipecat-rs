#!/usr/bin/env python3
"""Compile exact literal-tool declarations and functions from original string.rs."""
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
ADAPTER = HERE / "literal_oracle.rs"
SOURCE = "rust/crates/pipecat-text/src/string.rs"
RELEASE = "1.98.0"
def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def source_hashes():
    return {SOURCE: digest(ROOT / SOURCE)}
def extract():
    raw = (ROOT / SOURCE).read_bytes()
    def unique(anchor):
        needle = anchor.encode()
        if raw.count(needle) != 1:
            raise ValueError("ambiguous original anchor: " + anchor)
        return raw.index(needle)
    spans = [(unique("pub const SENTENCE_ENDING_PUNCTUATION:"),
              unique("pub fn resolve_sentence_tokenizer_language(")),
             (unique("pub(crate) fn char_to_byte("),len(raw))]
    return b"\n".join(raw[a:b] for a,b in spans), [
        dict(start=a,end=b,sha256=hashlib.sha256(raw[a:b]).hexdigest()) for a,b in spans]
def load(path):
    path = Path(path).resolve(strict=True)
    receipt = json.loads((path.parent / "receipt.json").read_text())
    extracted,spans = extract()
    if (receipt.get("schema") != "pipecat.hia.literal-original-oracle.v1"
        or receipt.get("original_sources") != source_hashes()
        or receipt.get("adapter_sha256") != digest(ADAPTER)
        or receipt.get("builder_sha256") != digest(__file__)
        or receipt.get("artifact_sha256") != digest(path)
        or receipt.get("extracted_sha256") != hashlib.sha256(extracted).hexdigest()
        or receipt.get("extracted_spans") != spans
        or receipt.get("rust_release") != RELEASE):
        raise ValueError("literal original oracle source/adapter/compiler binding mismatch")
    lib = C.CDLL(str(path))
    buf = [C.c_void_p,C.c_uint64]
    signatures = {"longest": buf*3,"tags":buf*3+[C.c_uint32,C.c_uint64]+buf,
                  "concat":buf*3,"ending":[C.c_uint32],"whitespace":[C.c_uint32]}
    for name,args in signatures.items():
        fn = getattr(lib,"oracle_literal_"+name)
        fn.argtypes = args;fn.restype = C.c_uint32
    lib.receipt = receipt
    return lib
def build(output,rustc):
    output = Path(output).absolute()
    if output.exists():
        raise ValueError("oracle output must be a new directory")
    compiler = Path(rustc).resolve(strict=True)
    version = subprocess.check_output([str(compiler),"-vV"],text=True,timeout=20)
    if "release: "+RELEASE+"\n" not in version:
        raise ValueError("requires Rust "+RELEASE)
    originals,adapter_hash,builder_hash = source_hashes(),digest(ADAPTER),digest(__file__)
    compiler_hash = digest(compiler)
    extracted,spans = extract()
    output.mkdir(parents=True)
    target = output / "original_literal.rs";target.write_bytes(extracted)
    local = output / ADAPTER.name;local.write_bytes(ADAPTER.read_bytes())
    artifact = output / "libliteral_oracle.so"
    env = dict(os.environ);env["PIPECAT_LITERAL_SOURCE"] = str(target)
    command = [str(compiler),"--edition=2021","--crate-name","pipecat_literal_original",
        "--crate-type=cdylib","-C","opt-level=2","-C","panic=abort","-C","target-cpu=x86-64",
        str(local),"-o",str(artifact)]
    result = subprocess.run(command,env=env,capture_output=True,text=True,timeout=120)
    (output / "rustc.stdout.log").write_text(result.stdout)
    (output / "rustc.stderr.log").write_text(result.stderr)
    if result.returncode:
        raise ValueError("original literal build failed: "+result.stderr)
    if (source_hashes() != originals or digest(ADAPTER) != adapter_hash
        or digest(__file__) != builder_hash or digest(compiler) != compiler_hash):
        raise ValueError("oracle inputs changed while compiling")
    receipt = dict(schema="pipecat.hia.literal-original-oracle.v1",original_sources=originals,
        extracted_sha256=hashlib.sha256(extracted).hexdigest(),extracted_spans=spans,
        adapter_sha256=adapter_hash,builder_sha256=builder_hash,artifact_sha256=digest(artifact),
        rust_release=RELEASE,rustc_sha256=compiler_hash,rustc_verbose_version=version,
        command=command,production_dependency=False,
        source_transform="Exact byte spans: punctuation constant/predicate and complete literal suffix, unchanged",
        adapter_role="Only record/UTF-8 marshalling and result publication; whitespace observation is Rust char::is_whitespace",
        excluded="SentenceX segmentation, regex sentence heuristics, and language normalization")
    (output / "receipt.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    return artifact
def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rustc",required=True);parser.add_argument("--output",required=True)
    args=parser.parse_args();print(json.dumps({"oracle":str(build(args.output,args.rustc))}))
if __name__ == "__main__":main()
