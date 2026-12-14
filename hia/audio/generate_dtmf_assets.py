#!/usr/bin/env python3
"""Package exact original DTMF WAV data without decoding or synthesizing PCM."""
from __future__ import annotations
import argparse
import hashlib
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
PACK=HERE/"assets/dtmf.pack"
MANIFEST=HERE/"dtmf_assets.manifest.json"
ORDER=["dtmf-1.wav","dtmf-2.wav","dtmf-3.wav","dtmf-4.wav","dtmf-5.wav","dtmf-6.wav","dtmf-7.wav","dtmf-8.wav","dtmf-9.wav","dtmf-0.wav","dtmf-pound.wav","dtmf-star.wav"]
EXPECTED={
    "dtmf-1.wav": "4d76a35085293345346785876de2dcee5614cd7f74d50e84ea296448cf663ee6",
    "dtmf-2.wav": "4bc40efffcdc69252740c15cb445c9425d2a338abf220c279672b4b298cc5976",
    "dtmf-3.wav": "68428681b58628e3af6a2f092dd9d3f2600ece06b9db3fa2cd70b286665df720",
    "dtmf-4.wav": "56cb063a2e83a78f8dd47c3c1dc7035198de9e6561a4ef53dd6dc2c670986b4c",
    "dtmf-5.wav": "941a6e4b2957db78f32303e127f05289aadb37b72958d1b4c18e23169d4231e6",
    "dtmf-6.wav": "f4088688922f68d2548e3eabaafcdb8d6b822cd8fe8e9922ca81c9668ea56c43",
    "dtmf-7.wav": "a6732c0025133e8445d7ddb0292eb06b2961b29fa8c876d7504cb5d2753a6bec",
    "dtmf-8.wav": "fc46cc2d74b6a328e6a6ce2c58296eaee4c0f803efa3f2da88ee0480ba0164fa",
    "dtmf-9.wav": "054c6be7c93cbcb2b87d596f97c3370d6760dc80a55e33428714559b893d0e9e",
    "dtmf-0.wav": "37076820c10f93ec3d307f34effcd973a59785c9c0ad2017e6e2880b48743e8d",
    "dtmf-pound.wav": "c64a44506405b808545939d123bd7c77910834cb458e0dd1292ea95278e3162c",
    "dtmf-star.wav": "9a642572e39be493f93055eea52a789969c686e0b400c3cd3d6d757b2aefb57b"
}
LENGTH=8078

def digest(value):
    return hashlib.sha256(value).hexdigest()

def materialize():
    data=bytearray(); rows=[]
    for key,name in enumerate(ORDER):
        source=ROOT/"rust/crates/pipecat-audio/assets"/name
        value=source.read_bytes()
        if len(value)!=LENGTH or digest(value)!=EXPECTED[name]:
            raise ValueError("original DTMF resource changed: "+str(source))
        rows.append(dict(key=key,character="1234567890#*"[key],
                         original_path=str(source.relative_to(ROOT)),offset=len(data),
                         length=len(value),sha256=digest(value)))
        data+=value
    manifest=dict(schema="pipecat.hia.dtmf-assets.v1",packing="Concatenate unchanged WAV files in KeypadEntry::ALL order; no header or padding",
                  pack_length=len(data),pack_sha256=digest(data),assets=rows)
    return bytes(data),json.dumps(manifest,indent=2,sort_keys=True)+"\n"

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check",action="store_true")
    args=parser.parse_args()
    data,manifest=materialize()
    if args.check:
        if PACK.read_bytes()!=data or MANIFEST.read_text()!=manifest:
            raise ValueError("DTMF resource pack/manifest is stale")
    else:
        PACK.parent.mkdir(parents=True,exist_ok=True)
        PACK.write_bytes(data);MANIFEST.write_text(manifest)
    print(json.dumps(dict(status="PASS",bytes=len(data),sha256=digest(data),assets=len(ORDER))))

if __name__=="__main__":
    main()
