#!/usr/bin/env python3
"""Retain original onset observations and exact downmix/configuration digests."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
import struct
from build_onset_oracle import load,source_hashes,digest,ADAPTER
from onset_cases import detection_cases,normalization_cases,configuration_rates,LEGACY
HERE=Path(__file__).resolve().parent
def observe(lib,row):
    raw=row["raw"];out=C.create_string_buffer(b"\xcc"*16)
    args=[raw,len(raw),row["rate"],row["channels"]]
    if row["mode"]=="default":
        status=lib.oracle_onset_default(*args,out,16)
    elif row["mode"]=="config":
        status=lib.oracle_onset_config(*args,
            struct.unpack("<Q",struct.pack("<d",float(row["frame"])))[0],
            struct.unpack("<Q",struct.pack("<d",float(row["hop"])))[0],
            row["threshold_bits"],
            struct.unpack("<Q",struct.pack("<d",float(row["minimum"]*row["hop"])))[0],out,16)
    else:
        status=lib.oracle_onset_prepared(*args,row["frame"],row["hop"],row["minimum"],row["gate_bits"],out,16)
    value=None
    if status==0:
        present,reserved,index=struct.unpack("<IIQ",out.raw[:16])
        assert reserved==0 and present in (0,1)
        value=index if present else None
    return dict(status=status,index=value)
def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle",type=Path,required=True)
    parser.add_argument("--output",type=Path,required=True)
    args=parser.parse_args()
    if args.output.exists():parser.error("--output must be new")
    lib=load(args.oracle);cases=[];full_default=full_config=prepared=0
    for row in detection_cases():
        item={k:v for k,v in row.items() if k!="raw"}
        item["input_sha256"]=hashlib.sha256(row["raw"]).hexdigest()
        if row["mode"]=="config":
            item["gate_bits"]=lib.oracle_onset_gate(row["threshold_bits"])
            full_config+=1
        elif row["mode"]=="default":full_default+=1
        else:prepared+=1
        item["expected"]=observe(lib,row)
        if "legacy_expected" in row:assert item["expected"]==dict(status=0,index=row["legacy_expected"])
        if row["mode"]=="config":
            trial=dict(row,mode="prepared",gate_bits=item["gate_bits"])
            assert observe(lib,trial)==item["expected"]
        cases.append(item)
    mono=[]
    for name,channels,raw in normalization_cases():
        size=len(raw)//(channels*2)*8;out=C.create_string_buffer(size)
        status=lib.oracle_onset_mono(raw,len(raw),16000,channels,out,size)
        assert status==size
        mono.append(dict(id=name,channels=channels,input_sha256=hashlib.sha256(raw).hexdigest(),
                         samples=size//8,mono_sha256=hashlib.sha256(out.raw[:size]).hexdigest()))
    inputs,results=hashlib.sha256(),hashlib.sha256()
    rates=configuration_rates()
    for rate in rates:
        out=C.create_string_buffer(32)
        assert lib.oracle_onset_default_config(rate,out,32)==0
        inputs.update(struct.pack("<I",rate));results.update(out.raw[:32])
    receipt=lib.receipt
    result=dict(schema="pipecat.hia.onset-original.v1",original_sources=source_hashes(),
        adapter_sha256=digest(ADAPTER),builder_sha256=digest(HERE/"build_onset_oracle.py"),
        recipes_sha256=digest(HERE/"onset_cases.py"),legacy_sha256=digest(LEGACY),
        oracle_artifact_sha256=digest(args.oracle),rust_release=receipt["rust_release"],
        full_original_default_cases=full_default,full_original_config_cases=full_config,
        source_extracted_prepared_cases=prepared,cases=cases,normalization=mono,
        configuration=dict(count=len(rates),input_sha256=inputs.hexdigest(),output_sha256=results.hexdigest()),
        default_gate_bits=lib.oracle_onset_gate(struct.unpack("<Q",struct.pack("<d",-40.0))[0]),
        producer="actual_original_rust_onset_and_exact_source_spans")
    args.output.parent.mkdir(parents=True,exist_ok=True)
    args.output.write_text(json.dumps(result,indent=2,sort_keys=True)+"\n")
    print(json.dumps({k:result[k] for k in ("full_original_default_cases","full_original_config_cases",
        "source_extracted_prepared_cases","configuration","default_gate_bits")}),flush=True)
if __name__=="__main__":main()
