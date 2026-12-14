#!/usr/bin/env python3
"""Build complete original text alignment code; never a production dependency."""
from __future__ import annotations
import argparse,ctypes as C,hashlib,json,os,platform,shutil,subprocess,tomllib
from pathlib import Path
HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
ADAPTER=HERE/"text_segment_map_oracle.rs"
LOCK=ROOT/"rust/Cargo.lock"
RELEASE="1.98.0"
MODULES=("alnum_utils","markup_utils","unicode_categories","text_segment_map")
SCHEMA="pipecat.hia.text-segment-map-original.v1"
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def source_hashes():
    base=ROOT/"rust/crates/pipecat-text"
    paths=[base/"src"/(n+".rs") for n in MODULES]+[base/"src/string.rs",base/"Cargo.toml"]
    return {str(p.relative_to(ROOT)):digest(p) for p in paths}
def locked_packages():
    return {(p["name"],p["version"]):(p.get("source"),p.get("checksum")) for p in tomllib.loads(LOCK.read_text())["package"]}
def extracted_string():
    source=(ROOT/"rust/crates/pipecat-text/src/string.rs").read_bytes()
    start=source.index(b"pub(crate) fn char_to_byte(")
    opening=source.index(b"{",start)
    depth=1;end=opening+1
    while depth:
        if source[end]==123:depth+=1
        if source[end]==125:depth-=1
        end+=1
    value=source[start:end]
    return value+b"\n",dict(start=start,end=end,sha256=hashlib.sha256(value).hexdigest())
def bindings(path):
    lib=C.CDLL(str(path))
    specs={"create":([C.c_void_p,C.c_uint64,C.POINTER(C.c_uint64)],C.c_uint32),
      "drop":([C.c_uint64],None),"event":([C.c_uint64,C.c_uint32,C.c_void_p,C.c_uint64],C.c_uint32),
      "snapshot":([C.c_uint64,C.c_void_p,C.c_uint64],C.c_uint32)}
    for name,(args,result) in specs.items():
        f=getattr(lib,"oracle_segment_"+name);f.argtypes,f.restype=args,result
    return lib
def load(path):
    path=Path(path).resolve(strict=True)
    r=json.loads(path.with_name("text-segment-map-original.build.json").read_text())
    if (r.get("schema")!=SCHEMA or r.get("original_sources")!=source_hashes()
        or r.get("original_lock_sha256")!=digest(LOCK) or r.get("adapter_sha256")!=digest(ADAPTER)
        or r.get("builder_sha256")!=digest(__file__) or r.get("artifact_sha256")!=digest(path)
        or r.get("rust_release")!=RELEASE or r.get("production_dependency") is not False
        or r.get("char_to_byte_extraction")!=extracted_string()[1]):
        raise ValueError("original alignment oracle bindings changed")
    packages=locked_packages()
    for d in r["dependencies"]:
        if packages.get((d["name"],d["version"]))!=(d.get("source"),d.get("checksum")):
            raise ValueError("original alignment dependency changed")
    lib=bindings(path);lib.receipt=r
    return lib
def build(output,cargo,rustc):
    output=Path(output).absolute()
    if output.exists():raise ValueError("--output must be new")
    cargo=Path(cargo).resolve(strict=True);rustc=Path(rustc).resolve(strict=True)
    version=subprocess.check_output([str(rustc),"-vV"],text=True,timeout=20)
    if "release: "+RELEASE+"\n" not in version:raise ValueError("requires Rust "+RELEASE)
    sources=source_hashes();lock_hash=digest(LOCK);adapter_hash=digest(ADAPTER);builder_hash=digest(__file__)
    compiler_hash=digest(rustc);cargo_hash=digest(cargo)
    packages=tomllib.loads(LOCK.read_text())["package"]
    versions={n:next(p["version"] for p in packages if p["name"]==n) for n in ("regex","unicode-normalization")}
    (output/"src").mkdir(parents=True)
    for name in MODULES:shutil.copyfile(ROOT/"rust/crates/pipecat-text/src"/(name+".rs"),output/"src"/(name+".rs"))
    string,span=extracted_string();(output/"src/string.rs").write_bytes(string)
    shutil.copyfile(ADAPTER,output/"src/lib.rs");shutil.copyfile(LOCK,output/"Cargo.lock")
    (output/"Cargo.toml").write_text('[package]\nname="pipecat-segment-original-oracle"\nversion="0.0.0"\nedition="2021"\n[lib]\ncrate-type=["cdylib"]\n[dependencies]\n'+''.join(n+'="='+v+'"\n' for n,v in versions.items())+'[profile.release]\nopt-level=2\npanic="abort"\n')
    env=dict(os.environ,RUSTC=str(rustc),CARGO_TARGET_DIR=str(output/"target"))
    command=[str(cargo),"build","--release"]
    result=subprocess.run(command,cwd=output,env=env,capture_output=True,text=True,timeout=300)
    (output/"cargo.stdout.log").write_text(result.stdout);(output/"cargo.stderr.log").write_text(result.stderr)
    if result.returncode:raise ValueError("original alignment build failed: "+result.stderr[-12000:])
    expected=locked_packages();deps=[]
    for row in tomllib.loads((output/"Cargo.lock").read_text())["package"]:
        if row["name"]=="pipecat-segment-original-oracle":continue
        if expected.get((row["name"],row["version"]))!=(row.get("source"),row.get("checksum")):
            raise ValueError("resolved dependency differs from original lock")
        deps.append(row)
    if source_hashes()!=sources or digest(LOCK)!=lock_hash or digest(ADAPTER)!=adapter_hash or digest(__file__)!=builder_hash or digest(rustc)!=compiler_hash or digest(cargo)!=cargo_hash:
        raise ValueError("oracle input changed during build")
    artifact=output/"libtext_segment_map_oracle.so"
    shutil.copyfile(output/"target/release/libpipecat_segment_original_oracle.so",artifact)
    r=dict(schema=SCHEMA,original_sources=sources,original_lock_sha256=lock_hash,
      adapter_sha256=adapter_hash,builder_sha256=builder_hash,artifact_sha256=digest(artifact),
      rust_release=RELEASE,rustc_sha256=compiler_hash,cargo_sha256=cargo_hash,
      rustc_verbose_version=version,cargo_version=subprocess.check_output([str(cargo),"--version"],text=True).strip(),
      dependencies=deps,char_to_byte_extraction=span,
      compiled_sources={str(p.relative_to(output)):digest(p) for p in sorted((output/"src").glob("*.rs"))},
      command=command,platform=platform.platform(),production_dependency=False,
      source_transform="Complete unchanged alnum_utils, markup_utils, unicode_categories and text_segment_map modules; exact char_to_byte function byte span.",
      adapter_role="Binary request parsing, lifetime transport, direct original method invocation, public snapshot serialization.")
    (output/"text-segment-map-original.build.json").write_text(json.dumps(r,indent=2,sort_keys=True)+"\n")
    return artifact
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--output",type=Path,required=True);p.add_argument("--cargo",required=True);p.add_argument("--rustc",required=True)
    a=p.parse_args();artifact=build(a.output,a.cargo,a.rustc)
    print(json.dumps(dict(status="PASS",artifact=str(artifact),sha256=digest(artifact))),flush=True)
if __name__=="__main__":main()
