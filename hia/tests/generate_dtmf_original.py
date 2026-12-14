#!/usr/bin/env python3
"""Observe original Rust DTMF PCM; never generate expectations with HIA."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from build_dtmf_oracle import load
from native import Buffer
from test_dtmf_native import retained_specs, digest

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    if args.output.exists(): parser.error("--output must be new")
    oracle=load(args.oracle); cases=[]
    for spec in retained_specs():
        size=2*(spec["rate"]*spec["duration"]//1000); out=Buffer(size)
        status=oracle.oracle_dtmf_generate(spec["key"],spec["rate"],spec["duration"],
                                          int(spec["amplitude_bits"],16),out.ptr,out.size)
        if status != size: raise ValueError((spec,status,size))
        out.assert_canaries(); pcm=out.bytes()
        cases.append(dict(input=spec,pcm_hex=pcm.hex(),pcm_sha256=digest(pcm)))
    receipt=oracle.receipt
    value=dict(schema="pipecat.hia.dtmf-original.v1",
               original_sources=receipt["original_sources"],
               adapter_sha256=receipt["adapter_sha256"],builder_sha256=receipt["builder_sha256"],
               oracle_receipt=receipt,cases=cases)
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(value,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(status="PASS",cases=len(cases),samples=sum(len(c["pcm_hex"])//4 for c in cases),
                          output=str(args.output),bytes=args.output.stat().st_size)))

if __name__ == "__main__":
    main()
