#!/usr/bin/env python3
"""Record complete unchanged original Rust alnum functions and Unicode controls."""
from __future__ import annotations
import argparse
import base64
import ctypes as C
import hashlib
import json
from pathlib import Path
import struct
import zlib
import build_alnum_oracle as original
from alnum_cases import cases,unicode_batches,definitions_digest

HERE=Path(__file__).resolve().parent
ROOT=HERE.parents[1]
MAX=(1<<32)-1
FILL=0xd3

def scalar_data(lib):
    folds=[];hasher=hashlib.sha256();valid=0
    counts=dict(letter=0,number=0,punctuation=0,whitespace=0)
    for start in range(0,0x110000,16384):
        count=min(16384,0x110000-start)
        output=C.create_string_buffer(count*16)
        answer=lib.oracle_alnum_scalars(start,count,output,count*16)
        if answer!=count*16:raise AssertionError(("scalar record shape/extent",start,answer))
        for at,row in enumerate(struct.iter_unpack("<4I",output.raw)):
            cp=start+at;flags,matching,filtered,typography=row
            if 0xd800<=cp<=0xdfff:
                if row!=(MAX,MAX,MAX,MAX):raise AssertionError("invalid scalar marker")
                continue
            valid+=1;hasher.update(struct.pack("<4I",*row))
            for name,mask in zip(counts,(1,2,4,8)):counts[name]+=int(bool(flags&mask))
            if flags&3:
                if filtered>0x10ffff or 0xd800<=filtered<=0xdfff:
                    raise AssertionError("original scalar fold is not one valid scalar")
                if cp!=filtered:folds.append([cp,filtered])
            elif filtered!=MAX:raise AssertionError("original non-alnum scalar survived")
    r=lib.receipt
    data={"schema":"pipecat.hia.alnum-unicode.v1"}
    for key in ("original_sources","original_lock_sha256","adapter_sha256","builder_sha256",
                "rust_release","rustc_sha256","unicode_versions"):
        data[key]=original.source_hashes() if key=="original_sources" else r[key]
    data.update(scalar_count=valid,
        scalar_record_format="u32le flags(L=1,N=2,P=4,PythonWhitespace=8), matching_scalar, alnum_scalar_or_ffffffff, typography_scalar; ascending valid scalars",
        scalar_record_sha256=hasher.hexdigest(),category_counts=counts,folds=folds)
    data["dependency_identities"]=sorted(
        [{key:row[key] for key in ("name","version","source","checksum")} for row in r["dependencies"]],
        key=lambda row:row["name"])
    return data

def invoke(lib,operation,raw,start=0,amount=0):
    source=C.create_string_buffer(raw)
    capacity=8 if operation>=5 else max(32,len(raw)*2+17)
    buffer=C.create_string_buffer(bytes([FILL])*(capacity+64))
    pointer=C.c_void_p(C.addressof(buffer)+32)
    answer=lib.oracle_alnum_text(operation,source,len(raw),start,amount,pointer,capacity)
    if answer>=0x80000000:raise AssertionError(("original call failed",operation,answer))
    used=8 if operation>=5 else (0 if operation==4 else answer)
    value=buffer.raw[32:32+used]
    if buffer.raw[:32]!=bytes([FILL])*32 or buffer.raw[32+used:capacity+64]!=bytes([FILL])*(capacity+32-used):
        raise AssertionError("original output tail/canary changed")
    if source.raw[:len(raw)]!=raw:raise AssertionError("original source changed")
    return answer,value

def record(lib,data):
    rows=[];calls=0
    for definition in cases():
        raw=definition["text"].encode()
        outputs=[]
        for operation in range(4):
            answer,value=invoke(lib,operation,raw);outputs.append(value.hex());calls+=1
        present,_=invoke(lib,4,raw);calls+=1
        cursors=[]
        for start,amount in definition["cursors"]:
            results=[]
            for operation in (5,6):
                answer,value=invoke(lib,operation,raw,start,amount);calls+=1
                if answer!=0:raise AssertionError("cursor original status")
                results.append(int.from_bytes(value,"little"))
            cursors.append([start,amount,*results])
        rows.append(dict(label=definition["label"],text=raw.hex(),
                         outputs=outputs,has=present,cursors=cursors))
    hashes=[hashlib.sha256() for _ in range(5)]
    batch_count,scalars=0,0
    for start,text in unicode_batches():
        raw=text.encode();batch_count+=1;scalars+=len(text)
        for operation in range(5):
            answer,value=invoke(lib,operation,raw);calls+=1
            hashes[operation].update(struct.pack("<II",answer,len(value))+value)
    payload=json.dumps(rows,ensure_ascii=True,separators=(",",":")).encode()
    return dict(schema="pipecat.hia.alnum-original.v1",original_sources=original.source_hashes(),
        original_lock_sha256=original.digest(original.LOCK),adapter_sha256=original.digest(original.ADAPTER),
        builder_sha256=original.digest(original.__file__),recorder_sha256=original.digest(__file__),
        cases_sha256=original.digest(HERE/"alnum_cases.py"),definitions_sha256=definitions_digest(),
        unicode_data_sha256=hashlib.sha256((json.dumps(data,separators=(",",":"))+"\n").encode()).hexdigest(),
        oracle_receipt=lib.receipt,case_count=len(rows),
        payload_sha256=hashlib.sha256(payload).hexdigest(),
        cases_zlib_base64=base64.b64encode(zlib.compress(payload,9)).decode(),
        original_text_and_cursor_calls=calls,
        unicode_text_batches=dict(batch_count=batch_count,scalar_count=scalars,
            record_format="u32le status,u32le payload_bytes,payload; ascending 2048-codepoint blocks, surrogates omitted",
            operation_sha256=[h.hexdigest() for h in hashes]))

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle",type=Path,required=True)
    parser.add_argument("--unicode-output",type=Path,required=True)
    parser.add_argument("--fixture-output",type=Path,required=True)
    args=parser.parse_args()
    lib=original.load(args.oracle);data=scalar_data(lib)
    raw=json.dumps(data,separators=(",",":"))+"\n"
    if args.unicode_output.exists():
        if args.unicode_output.read_text()!=raw:
            raise ValueError("existing Unicode data differs from actual original enumeration")
    else:
        args.unicode_output.parent.mkdir(parents=True,exist_ok=True)
        args.unicode_output.write_text(raw)
    if args.fixture_output.exists():raise ValueError("original fixture output must be new")
    fixture=record(lib,data)
    args.fixture_output.parent.mkdir(parents=True,exist_ok=True)
    args.fixture_output.write_text(json.dumps(fixture,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(status="PASS",scalar_count=data["scalar_count"],fold_count=len(data["folds"]),
        scalar_record_sha256=data["scalar_record_sha256"],cases=fixture["case_count"],
        original_text_and_cursor_calls=fixture["original_text_and_cursor_calls"],
        unicode_text_batches=fixture["unicode_text_batches"],
        unicode_sha256=original.digest(args.unicode_output),
        fixture_sha256=original.digest(args.fixture_output))),flush=True)

if __name__=="__main__":
    main()
