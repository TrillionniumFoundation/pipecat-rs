#!/usr/bin/env python3
"""Build all unchanged original alnum/markup/category modules with pinned dependencies."""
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
import tomllib

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[1]
ADAPTER = HERE / "alnum_oracle.rs"
RELEASE = "1.98.0"
MODULES = ("alnum_utils", "markup_utils", "unicode_categories")
LOCK = ROOT / "rust/Cargo.lock"
SCHEMA = "pipecat.hia.alnum-original-oracle.v1"

def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

def source_hashes():
    base = ROOT / "rust/crates/pipecat-text"
    paths = [base / "src" / (name+".rs") for name in MODULES] + [base/"Cargo.toml"]
    return {str(path.relative_to(ROOT)):digest(path) for path in paths}

def locked_packages():
    return {(row["name"],row["version"]):(row.get("source"),row.get("checksum"))
            for row in tomllib.loads(LOCK.read_text())["package"]}

def bindings(path):
    library = C.CDLL(str(path))
    library.oracle_alnum_scalars.argtypes = [C.c_uint32,C.c_uint32,C.c_void_p,C.c_uint64]
    library.oracle_alnum_scalars.restype = C.c_uint32
    library.oracle_alnum_text.argtypes = [
        C.c_uint32,C.c_void_p,C.c_uint64,C.c_uint64,C.c_uint64,C.c_void_p,C.c_uint64]
    library.oracle_alnum_text.restype = C.c_uint32
    for name in ("rust","nfd"):
        function = getattr(library,"oracle_alnum_"+name+"_unicode_version")
        function.argtypes, function.restype = [],C.c_uint32
    return library

def unicode_versions(library):
    def text(number):
        return ".".join(str(part) for part in (number//10000,(number//100)%100,number%100))
    return {"original_categories":"15.0.0",
            "rust_lowercase":text(library.oracle_alnum_rust_unicode_version()),
            "unicode_normalization_nfd":text(library.oracle_alnum_nfd_unicode_version())}

def load(path):
    path = Path(path).resolve(strict=True)
    receipt = json.loads(path.with_name("alnum-original.build.json").read_text())
    if (receipt.get("schema") != SCHEMA or receipt.get("original_sources") != source_hashes()
        or receipt.get("original_lock_sha256") != digest(LOCK)
        or receipt.get("adapter_sha256") != digest(ADAPTER)
        or receipt.get("builder_sha256") != digest(__file__)
        or receipt.get("artifact_sha256") != digest(path)
        or receipt.get("rust_release") != RELEASE
        or receipt.get("production_dependency") is not False):
        raise ValueError("alnum original oracle source/adapter/dependency/compiler binding changed")
    expected = locked_packages()
    for row in receipt["dependencies"]:
        if expected.get((row["name"],row["version"])) != (row.get("source"),row.get("checksum")):
            raise ValueError("alnum original dependency changed")
    library = bindings(path)
    if unicode_versions(library) != receipt["unicode_versions"]:
        raise ValueError("original Unicode database version mismatch")
    library.receipt = receipt
    return library

def build(output,cargo,rustc):
    output = Path(output).absolute()
    if output.exists():
        raise ValueError("oracle --output must be a new directory")
    compiler = Path(rustc).resolve(strict=True)
    cargo = Path(cargo).resolve(strict=True)
    version = subprocess.check_output([str(compiler),"-vV"],text=True,timeout=20)
    if "release: "+RELEASE+"\n" not in version:
        raise ValueError("original oracle requires Rust "+RELEASE)
    originals,lock_hash,adapter_hash,builder_hash = source_hashes(),digest(LOCK),digest(ADAPTER),digest(__file__)
    compiler_hash,cargo_hash = digest(compiler),digest(cargo)
    packages = tomllib.loads(LOCK.read_text())["package"]
    versions = {name:next(row["version"] for row in packages if row["name"]==name)
                for name in ("regex","unicode-normalization")}
    (output/"src").mkdir(parents=True)
    for name in MODULES:
        shutil.copyfile(ROOT/"rust/crates/pipecat-text/src"/(name+".rs"),output/"src"/(name+".rs"))
    shutil.copyfile(ADAPTER,output/"src/lib.rs")
    shutil.copyfile(LOCK,output/"Cargo.lock")
    (output/"Cargo.toml").write_text(
        '[package]\nname="pipecat-alnum-original-oracle"\nversion="0.0.0"\nedition="2021"\n'
        '[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'
        +''.join(name+'="='+value+'"\n' for name,value in versions.items())
        +'[profile.release]\nopt-level=2\npanic="abort"\n')
    environment = dict(os.environ,RUSTC=str(compiler),CARGO_TARGET_DIR=str(output/"target"))
    command = [str(cargo),"build","--release"]
    result = subprocess.run(command,cwd=output,env=environment,capture_output=True,text=True,timeout=300)
    (output/"cargo.stdout.log").write_text(result.stdout)
    (output/"cargo.stderr.log").write_text(result.stderr)
    if result.returncode:
        raise ValueError("unchanged original alnum build failed: "+result.stderr[-12000:])
    expected = locked_packages()
    dependencies = []
    for row in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
        if row["name"] == "pipecat-alnum-original-oracle":
            continue
        if expected.get((row["name"],row["version"])) != (row.get("source"),row.get("checksum")):
            raise ValueError("resolved dependency differs from original lock: "+str(row))
        dependencies.append(row)
    if (source_hashes()!=originals or digest(LOCK)!=lock_hash or digest(ADAPTER)!=adapter_hash
        or digest(__file__)!=builder_hash or digest(compiler)!=compiler_hash or digest(cargo)!=cargo_hash):
        raise ValueError("oracle inputs changed while building")
    artifact = output/"libalnum_oracle.so"
    shutil.copyfile(output/"target/release/libpipecat_alnum_original_oracle.so",artifact)
    library = bindings(artifact)
    receipt = dict(schema=SCHEMA,original_sources=originals,original_lock_sha256=lock_hash,
        adapter_sha256=adapter_hash,builder_sha256=builder_hash,artifact_sha256=digest(artifact),
        rust_release=RELEASE,rustc_sha256=compiler_hash,cargo_sha256=cargo_hash,
        rustc_verbose_version=version,cargo_version=subprocess.check_output([str(cargo),"--version"],text=True).strip(),
        dependencies=dependencies,unicode_versions=unicode_versions(library),
        compiled_sources={str(path.relative_to(output)):digest(path) for path in sorted((output/"src").glob("*.rs"))},
        command=command,platform=platform.platform(),production_dependency=False,
        source_transform="None: complete alnum_utils.rs, markup_utils.rs and unicode_categories.rs copied byte for byte",
        adapter_role="Bounded C transport, output serialization, and direct invocation of original public functions/category predicates")
    (output/"alnum-original.build.json").write_text(json.dumps(receipt,indent=2,sort_keys=True)+"\n")
    return artifact

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output",type=Path,required=True)
    parser.add_argument("--cargo",required=True)
    parser.add_argument("--rustc",required=True)
    args = parser.parse_args()
    path = build(args.output,args.cargo,args.rustc)
    print(json.dumps({"status":"PASS","artifact":str(path),"artifact_sha256":digest(path)}),flush=True)

if __name__=="__main__":
    main()
