#!/usr/bin/env python3
"""Record snapshots from the unchanged original Rust TextSegmentMap."""
from __future__ import annotations
import argparse,base64,ctypes as C,hashlib,json,sys,zlib
from pathlib import Path
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import build_text_segment_map_oracle as original
import text_segment_map_cases as definitions
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def read_snapshot(lib,handle):
    out=C.create_string_buffer(1048576)
    n=lib.oracle_segment_snapshot(handle,out,len(out))
    if n>=0x80000000:raise ValueError("original snapshot failed: "+hex(n))
    return out.raw[:n]
def record(path,output):
    lib=original.load(path);cases=definitions.cases();rows=[];events=snapshots=0
    for case in cases:
        request=definitions.packet(case);source=C.create_string_buffer(request);handle=C.c_uint64()
        status=lib.oracle_segment_create(source,len(request),C.byref(handle))
        row=dict(status=int(status),initial=None,events=[])
        if status==0:
            try:
                row["initial"]=read_snapshot(lib,handle).hex();snapshots+=1
                for operation,word in case["steps"]:
                    word=word.encode();buf=C.create_string_buffer(word)
                    result=lib.oracle_segment_event(handle,{"advance":0,"reset":1,"belongs":2}[operation],buf,len(word))
                    row["events"].append([int(result),read_snapshot(lib,handle).hex()])
                    events+=1;snapshots+=1
            finally:lib.oracle_segment_drop(handle)
        rows.append(row)
    raw=json.dumps(rows,separators=(",",":"),ensure_ascii=True).encode()
    data=dict(schema="pipecat.hia.text-segment-map-original-fixture.v1",oracle_receipt=lib.receipt,
       recorder_sha256=digest(__file__),definitions_sha256=digest(definitions.__file__),
       source_trace_sha256=digest(definitions.SOURCE_TRACES),
       cases_sha256=hashlib.sha256(json.dumps(cases,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode()).hexdigest(),
       case_count=len(cases),event_count=events,snapshot_count=snapshots,
       payload_sha256=hashlib.sha256(raw).hexdigest(),
       rows_zlib_base64=base64.b64encode(zlib.compress(raw,9)).decode())
    output=Path(output);output.parent.mkdir(parents=True,exist_ok=True)
    output.write_text(json.dumps(data,indent=2,sort_keys=True)+"\n")
    return dict(status="PASS",cases=len(cases),events=events,snapshots=snapshots,bytes=output.stat().st_size,sha256=digest(output))
def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--oracle",required=True);p.add_argument("--output",required=True)
    a=p.parse_args();print(json.dumps(record(a.oracle,a.output)),flush=True)
if __name__=="__main__":main()
