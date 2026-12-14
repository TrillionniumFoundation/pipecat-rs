#!/usr/bin/env python3
"""Paired native scalar-add timing; Rust only drives function pointers."""
from __future__ import annotations
import argparse
import ctypes as C
import datetime
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import random
import statistics
import time
from native import Buffer,load_module
from build_float64_accum_oracle import load as load_oracle
from float64_accum_cases import SIGN,FRAC,INF,bits,number,canonical,audio_chains

def distribution(values):
    ordered=sorted(values)
    return dict(count=len(values),median_seconds=statistics.median(values),
        p95_nearest_rank_seconds=ordered[math.ceil(.95*len(values))-1],
        minimum_seconds=min(values),maximum_seconds=max(values))
def compact(value):
    if isinstance(value,float):return round(value,9)
    if isinstance(value,list):return [compact(x) for x in value]
    if isinstance(value,dict):return {k:compact(v) for k,v in value.items()}
    return value
def cases():
    audio=[]
    for initial,terms in audio_chains():
        accumulator=initial
        for term in terms:
            audio.append((accumulator,term))
            accumulator=canonical(bits(number(accumulator)+number(term)))
            if len(audio)==4096:break
        if len(audio)==4096:break
    rng=random.Random(0x5CA1AADD)
    normal=[];cancel=[];fallback=[]
    for index in range(4096):
        a=(rng.getrandbits(1)<<63)|(rng.randrange(1,2047)<<52)|rng.getrandbits(52)
        b=(rng.getrandbits(1)<<63)|(rng.randrange(1,2047)<<52)|rng.getrandbits(52)
        normal.append((a,b))
        top=(rng.randrange(900,1100)<<52)|rng.getrandbits(52)
        bottom=top-rng.randrange(1,2048)
        sign=rng.getrandbits(1)<<63
        cancel.append((top|sign,bottom|(sign^SIGN)))
        if index%4==0:fallback.append((rng.randrange(1,FRAC+1)|sign,b))
        elif index%4==1:fallback.append((INF|rng.getrandbits(52)|sign,b))
        elif index%4==2:fallback.append(((1<<52)+rng.randrange(1,2048),(1<<52)|SIGN))
        else:fallback.append((a,INF|SIGN))
    return [("audio_operands",audio),("normal_exponents",normal),
            ("near_cancellation",cancel),("fallback_inputs_or_results",fallback)]

def measure(oracle,fast,previous,name,rows,rounds,repetitions):
    left=(C.c_uint64*len(rows))(*(x[0] for x in rows))
    right=(C.c_uint64*len(rows))(*(x[1] for x in rows))
    before=(bytes(left),bytes(right))
    pointers=[C.cast(fn,C.c_void_p) for fn in (fast,previous)]
    report=Buffer(64,fill=0xa5)
    status=oracle.oracle_accum_batch(left,right,len(rows),*pointers,report.ptr)
    if status:raise AssertionError(("scalar correctness",name,status,report.bytes().hex()))
    report.assert_canaries()
    warm=[oracle.oracle_accum_benchmark(left,right,len(rows),4,mode,*pointers) for mode in (0,1)]
    if warm[0]!=warm[1]:raise AssertionError("warmup checksum mismatch")
    times={"fast":[],"previous":[]};trials=[];expected=None
    for repetition in range(repetitions):
        pair={}
        for label,mode in ([("previous",1),("fast",0)] if repetition%2==0 else [("fast",0),("previous",1)]):
            started=time.perf_counter();cpu=time.process_time()
            checksum=oracle.oracle_accum_benchmark(left,right,len(rows),rounds,mode,*pointers)
            wall=time.perf_counter()-started;used_cpu=time.process_time()-cpu
            pair[label]=dict(wall_seconds=wall,process_cpu_seconds=used_cpu,checksum=hex(checksum))
            times[label].append(wall)
            if expected is None:expected=checksum
            if checksum!=expected:raise AssertionError(("scalar checksum mismatch",name,label))
        trials.append(dict(repetition=repetition,observations=pair))
    if (bytes(left),bytes(right))!=before:raise AssertionError("input mutation")
    result=dict(name=name,pairs_per_round=len(rows),rounds=rounds,repetitions=repetitions,
        calls_per_trial=len(rows)*rounds,timing={k:distribution(v) for k,v in times.items()},
        scalar_median_speedup=statistics.median(times["previous"])/statistics.median(times["fast"]),
        all_checksums_equal=True,trials=trials)
    print(json.dumps(dict(case=name,speedup=result["scalar_median_speedup"],
        fast_ns_per_call=result["timing"]["fast"]["median_seconds"]*1e9/result["calls_per_trial"],
        previous_ns_per_call=result["timing"]["previous"]["median_seconds"]*1e9/result["calls_per_trial"])),flush=True)
    return result

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",required=True,type=Path)
    parser.add_argument("--oracle",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    parser.add_argument("--rounds",type=int,default=64)
    parser.add_argument("--repetitions",type=int,default=5)
    args=parser.parse_args()
    if args.rounds<1 or args.repetitions<1:parser.error("positive rounds/repetitions required")
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(args.build)
    lib=load_module("numeric/float64_accum");oracle=load_oracle(args.oracle)
    mxcsr=oracle.oracle_accum_mxcsr()
    if mxcsr&0xe040 or mxcsr&0x1f80!=0x1f80:raise RuntimeError("invalid hardware oracle environment")
    model="unknown"
    if Path("/proc/cpuinfo").exists():
        model=next((line.split(":",1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
            if line.startswith("model name")),"unknown")
    started=datetime.datetime.now(datetime.timezone.utc).isoformat()
    before=list(os.getloadavg()) if hasattr(os,"getloadavg") else None
    measurements=[measure(oracle,lib.pc_f64_add_fast,lib.pc_f64_add,name,rows,args.rounds,args.repetitions)
                  for name,rows in cases()]
    receipt=lib.hia_receipt
    result=dict(schema="pipecat.hia.float64-accum-scalar-benchmark.v1",
        started_utc=started,completed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        environment=dict(platform=platform.platform(),cpu_model=model,logical_cpus=os.cpu_count(),
            machine=platform.machine(),python=platform.python_version(),libc=list(platform.libc_ver()),
            load_before=before,load_after=list(os.getloadavg()) if hasattr(os,"getloadavg") else None),
        methodology="Single process, five old/fast pairs with alternating order; independent Rust test driver invokes scalar native HIA function pointers, identical checksum transport and loop count; allocation and validation excluded; native per-call time is total driver time divided by calls, so driver overhead remains included; full streaming measurements are a separate requirement",
        timing_serialization="Seconds rounded to nine decimal places; computations use original observations",
        native=dict(module=receipt["module"],source_sha256=receipt["source_sha256"],
            abi_sha256=receipt["abi_sha256"],assembled_source_sha256=receipt["assembled_source_sha256"],
            artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"]),
        oracle=dict(source_sha256=oracle.receipt["source_sha256"],
            builder_sha256=oracle.receipt["builder_sha256"],artifact_sha256=oracle.receipt["artifact_sha256"]),
        benchmark_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        measurements=measurements)
    args.output.write_text(json.dumps(compact(result),separators=(",",":"),sort_keys=True)+"\n")
    print(json.dumps(dict(output=str(args.output),cases=len(measurements))),flush=True)
if __name__=="__main__":main()
