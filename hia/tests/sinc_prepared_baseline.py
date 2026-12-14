"""Load a source-bound frozen prepared-stream baseline in an isolated test loader."""
from __future__ import annotations
import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
HERE=Path(__file__).resolve().parent
BASELINE_SOURCE="fa4183c9b9b26076b6a6f352fc0a4e95ceb498cdd26192f8e1eb857ffdda85dc"
BASELINE_ABI="45ee1ea8126e4851bb1e9c83e05d8db52133fa53ddd9dd51f02b73b206f0ccba"
BASELINE_ASSEMBLED="21c66e687f1c64254fa1b41c642760ce5fc15d615860d8f7ece5d2fb05784801"
PROFILES={
    "prepared_v1":(BASELINE_SOURCE,BASELINE_ABI,BASELINE_ASSEMBLED),
    "fast_add_v1":(
        "2c6f6f112479e35e2d344c3f475df4aaa693d085dd98837581dc99baf6c7fcfe",
        "8ef9701d115ee7e4a4c3a4e1cbd5b311e5ec0b73352089ced3ad7e8c97edbb3d",
        "9acff62c36f732f224e37206ea1e54da3858e6e6e678f7723f9e9a66fcd3d535"),
    "pcm16_fast_v1":(
        "b2deea377d6923545cda61190fef5ac32d47ec788c2904503f1913650fd7e804",
        "96a282fff73ba738f52f0277ef640f486f8a2f058452de6a5b09003e386e1872",
        "6407725c9f50809df628d31dfd93100a0a464b4d963294103685332e1d7730cf"),
}
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def receipt_for(build,profile="prepared_v1"):
    if profile not in PROFILES:raise ValueError("unknown frozen baseline profile: "+str(profile))
    source,abi,assembled=PROFILES[profile]
    receipt=json.loads((Path(build)/"audio/sinc_prepared_stream.build.json").read_text())
    if (receipt.get("source_sha256")!=source or receipt.get("abi_sha256")!=abi
        or receipt.get("assembled_source_sha256")!=assembled):
        raise ValueError("baseline does not match frozen profile "+profile)
    return receipt
def capture(build,snapshot,source_root,profile="prepared_v1"):
    build,snapshot,source_root=Path(build),Path(snapshot),Path(source_root)
    receipt=receipt_for(build,profile)
    if snapshot.exists():raise ValueError("baseline snapshot directory must be new")
    files={}
    for item in receipt["inputs"]:
        path=source_root/"hia"/(item["module"]+".hia")
        if not path.exists():path=path.with_suffix(".hepta")
        if digest(path)!=item["source_sha256"]:raise ValueError("baseline source changed: "+str(path))
        files[path.relative_to(source_root)]=path.read_bytes()
        abi=path.with_suffix(".abi.json")
        if item["abi_sha256"] is not None:
            if digest(abi)!=item["abi_sha256"]:raise ValueError("baseline ABI changed: "+str(abi))
            files[abi.relative_to(source_root)]=abi.read_bytes()
    lock=source_root/"hia/toolchain.lock.json"
    if digest(lock)!=receipt["compiler"]["lock_sha256"]:raise ValueError("baseline lock changed")
    files[lock.relative_to(source_root)]=lock.read_bytes()
    snapshot.mkdir(parents=True)
    for relative,content in files.items():
        path=snapshot/relative;path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(content)
    return len(files)
def load_baseline(build,snapshot=None,profile="prepared_v1"):
    build=Path(build).resolve(strict=True)
    snapshot=Path(snapshot).resolve(strict=True) if snapshot else build/"source_snapshot"
    expected=receipt_for(build,profile)
    spec=importlib.util.spec_from_file_location("pipecat_previous_prepared_native_"+profile,HERE/"native.py")
    loader=importlib.util.module_from_spec(spec);spec.loader.exec_module(loader)
    loader.HIA_ROOT=snapshot/"hia"
    prior=os.environ.get("PIPECAT_HIA_BUILD_DIR")
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(build)
    try:library=loader.load_module("audio/sinc_prepared_stream")
    finally:
        if prior is None:os.environ.pop("PIPECAT_HIA_BUILD_DIR",None)
        else:os.environ["PIPECAT_HIA_BUILD_DIR"]=prior
    if library.hia_receipt!=expected:raise ValueError("baseline receipt changed while loading")
    return library
def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",required=True,type=Path)
    parser.add_argument("--snapshot",required=True,type=Path)
    parser.add_argument("--source-root",required=True,type=Path)
    parser.add_argument("--profile",choices=tuple(PROFILES),default="prepared_v1")
    args=parser.parse_args()
    count=capture(args.build,args.snapshot,args.source_root,args.profile)
    library=load_baseline(args.build,args.snapshot,args.profile)
    print(json.dumps(dict(profile=args.profile,snapshot=str(args.snapshot),files=count,source_sha256=library.hia_receipt["source_sha256"])))
if __name__=="__main__":main()
