#!/usr/bin/env python3
"""Retain results obtained by calling the exact original Rust literal functions."""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
from pathlib import Path
from build_literal_oracle import load,source_hashes,digest,ADAPTER,extract
from literal_cases import longest_cases,tag_cases,concat_cases,stream_cases,pack,canonical,NONE
HERE=Path(__file__).resolve().parent

def observe(lib,row):
    pool,records=pack(row)
    p=C.create_string_buffer(pool);r=C.create_string_buffer(records)
    tail=[C.cast(p,C.c_void_p),len(pool),C.cast(r,C.c_void_p),len(records)]
    kind=row["kind"]
    if kind in ("longest","tags"):
        raw=row["text"].encode();s=C.create_string_buffer(raw)
        args=[C.cast(s,C.c_void_p),len(raw)]+tail
        if kind=="longest":return lib.oracle_literal_longest(*args)
        out=C.create_string_buffer(16)
        result=lib.oracle_literal_tags(*args,NONE if row["current"] is None else row["current"],
            row["index"],out,16)
        if result:raise ValueError("original tags rejected recipe: "+hex(result))
        import struct
        tag,reserved,index=struct.unpack("<IIQ",out.raw)
        if reserved:raise ValueError("original reserved bytes are nonzero")
        return [None if tag==NONE else tag,index]
    out=C.create_string_buffer(1048576)
    result=lib.oracle_literal_concat(*tail,out,1048576)
    if result>=0x80000000:raise ValueError("original concat rejected recipe: "+hex(result))
    return out.raw[:result].hex()

def generate(lib):
    extracted,spans=extract()
    result=dict(schema="pipecat.hia.literal-original.v1",original_sources=source_hashes(),
        adapter_sha256=digest(ADAPTER),builder_sha256=digest(HERE/"build_literal_oracle.py"),
        recipes_sha256=digest(HERE/"literal_cases.py"),producer_sha256=digest(__file__),
        original_extracted_sha256=hashlib.sha256(extracted).hexdigest(),original_spans=spans,
        rust_release=lib.receipt["rust_release"],original_artifact_sha256=lib.receipt["artifact_sha256"])
    for name,factory in (("longest",longest_cases),("tags",tag_cases),("concat",concat_cases)):
        inputs=hashlib.sha256();values=[]
        for row in factory():inputs.update(canonical(row)+b"\n");values.append(observe(lib,row))
        result[name]=dict(count=len(values),inputs_sha256=inputs.hexdigest(),results=values)
    streams=[];stream_hash=hashlib.sha256()
    for sequence in stream_cases():
        stream_hash.update(canonical(sequence)+b"\n")
        current,index=None,0;values=[]
        for text in sequence["prefixes"]:
            current,index=observe(lib,dict(kind="tags",text=text,tags=sequence["tags"],current=current,index=index))
            values.append([current,index])
        streams.append(values)
    result["streams"]=dict(inputs_sha256=stream_hash.hexdigest(),results=streams,count=len(streams),
                           calls=sum(map(len,streams)))
    punctuation=[];whitespace=[];valid=0
    for cp in range(0x110000):
        if 0xd800<=cp<=0xdfff:continue
        valid+=1
        if lib.oracle_literal_ending(cp):punctuation.append(cp)
        if lib.oracle_literal_whitespace(cp):whitespace.append(cp)
    result["unicode"]=dict(valid_scalars=valid,punctuation=punctuation,whitespace=whitespace,
        observation="Both tables exhaustively queried from original Rust / Rust char::is_whitespace")
    return result

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle",required=True);parser.add_argument("--output",required=True)
    args=parser.parse_args();result=generate(load(args.oracle))
    Path(args.output).parent.mkdir(parents=True,exist_ok=True)
    Path(args.output).write_text(json.dumps(result,ensure_ascii=False,sort_keys=True,separators=(",",":"))+"\n")
    print(json.dumps({name:result[name]["count"] for name in ("longest","tags","concat","streams")}
        | dict(stream_calls=result["streams"]["calls"],unicode_scalars=result["unicode"]["valid_scalars"],
               output=str(args.output),bytes=Path(args.output).stat().st_size)))
if __name__=="__main__":main()
