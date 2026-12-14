#!/usr/bin/env python3
"""Retain PCM produced by original load_dtmf_audio, with its original static assets."""
from __future__ import annotations
import argparse,base64,json,zlib
from pathlib import Path
from native import Buffer
from build_dtmf_assets_oracle import load
from test_dtmf_assets_native import retained_specs,digest,PACK_PATH

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    if args.output.exists():parser.error("--output must be new")
    oracle=load(args.oracle);cases=[]
    for spec in retained_specs():
        size=2*((spec["rate"]+1)//2);out=Buffer(size)
        status=oracle.oracle_dtmf_asset_load(spec["key"],spec["rate"],out.ptr,out.size)
        if status!=size:raise ValueError((spec,status,size))
        out.assert_canaries();pcm=out.bytes()
        cases.append(dict(input=spec,pcm_bytes=len(pcm),pcm_sha256=digest(pcm),
            pcm_zlib_base64=base64.b64encode(zlib.compress(pcm,9)).decode("ascii")))
    receipt=oracle.receipt
    value=dict(schema="pipecat.hia.dtmf-assets-original.v1",
        original_sources=receipt["original_sources"],adapter_sha256=receipt["adapter_sha256"],
        builder_sha256=receipt["builder_sha256"],pack_sha256=digest(PACK_PATH.read_bytes()),
        oracle_receipt=receipt,cases=cases)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(value,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(status="PASS",cases=len(cases),samples=sum(c["pcm_bytes"]//2 for c in cases),
        output=str(args.output),bytes=args.output.stat().st_size)))

if __name__=="__main__":
    main()
