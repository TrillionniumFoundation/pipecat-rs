#!/usr/bin/env python3
"""Pair compact and previous PCM16 products, including actual native sinc phase rows."""
from __future__ import annotations
import argparse
import ctypes as C
import datetime
import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import statistics
import struct
import time
from native import Buffer,load_module
from build_float64_pcm16_fast_oracle import load as load_oracle
from float64_pcm16_cases import benchmark_pairs
from sinc_prepared_baseline import load_baseline
SIGN=1<<63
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
def phase_rows(prepared,config):
    input_rate,output_rate,channels=config
    bank=Buffer(prepared.pc_sinc_prepared_bank_bytes(*config),fill=0xd3)
    status=prepared.pc_sinc_prepared_bank_init(bank.ptr,bank.size,*config)
    if status:raise AssertionError(("native phase preparation",status))
    raw=bank.bytes();header=struct.unpack("<12Q",raw[:96])
    radius,divisor,phases,table,total,mode=header[6:]
    if mode!=1 or total!=len(raw):raise AssertionError("native bank shape")
    stride=(2*radius+2)*8
    frames=output_rate//100
    rows=[]
    for output_index in range(frames,2*frames):
        center,remainder=divmod(output_index*input_rate,output_rate)
        phase=remainder//divisor
        for channel in range(channels):
            for offset in range(-radius,radius+1):
                weight=struct.unpack_from("<Q",raw,96+phase*stride+(offset+radius)*8)[0]
                if weight==0x7ff8000000000001:continue
                frame=center+offset
                if frame<0:raise AssertionError("trace must be beyond the leading edge")
                sample=((frame*271+channel*10091)%65536)-32768
                rows.append((weight,sample))
    bank.assert_canaries()
    if bank.bytes()!=raw:raise AssertionError("native bank changed")
    return rows,dict(config=config,output_indices=[frames,2*frames],
        phase_count=phases,radius=radius,products=len(rows),
        bank_sha256=hashlib.sha256(raw).hexdigest(),
        provenance="Native prepared version-1 bank; exact phase/offset/sample indices of a steady segment of the same deterministic PCM signal used by the streaming benchmark; test-only corpus extraction")

def measure(lib,oracle,name,rows,metadata,target_calls,repetitions):
    count=len(rows);rounds=max(1,(target_calls+count-1)//count)
    weights=(C.c_uint64*count)(*(x[0] for x in rows))
    samples=(C.c_int16*count)(*(x[1] for x in rows))
    before=(bytes(weights),bytes(samples))
    functions=[C.cast(getattr(lib,n),C.c_void_p) for n in
               ("pc_f64_mul_i16_fast","pc_f64_mul_i16","pc_f64_from_i64","pc_f64_mul")]
    report=Buffer(72,fill=0xa5)
    status=oracle.oracle_pcm16_fast_batch(weights,samples,count,*functions,report.ptr)
    if status:raise AssertionError(("qualification",name,status,report.bytes().hex()))
    report.assert_canaries()
    warm=[oracle.oracle_pcm16_fast_benchmark(weights,samples,count,2,mode,*functions[:2])
          for mode in (0,1)]
    if warm[0]!=warm[1]:raise AssertionError("warmup checksum mismatch")
    timings={"fast":[],"previous":[]};trials=[];expected=None
    for repetition in range(repetitions):
        pair={}
        for label,mode in ([("previous",1),("fast",0)] if repetition%2==0 else [("fast",0),("previous",1)]):
            started=time.perf_counter();cpu=time.process_time()
            checksum=oracle.oracle_pcm16_fast_benchmark(weights,samples,count,rounds,mode,*functions[:2])
            wall=time.perf_counter()-started;used_cpu=time.process_time()-cpu
            pair[label]=dict(wall_seconds=wall,process_cpu_seconds=used_cpu,checksum=hex(checksum))
            timings[label].append(wall)
            if expected is None:expected=checksum
            if checksum!=expected:raise AssertionError(("measured checksum mismatch",name))
        trials.append(dict(repetition=repetition,observations=pair))
    if (bytes(weights),bytes(samples))!=before:raise AssertionError("input mutation")
    profile={"normal_nonzero":0,"finite_normal_zero":0,"fallback":0}
    for weight,sample in rows:
        exponent=(weight>>52)&2047
        category=("finite_normal_zero" if sample==0 and 1<=exponent<=2046 else
                  "normal_nonzero" if sample!=0 and 1<=exponent<=2030 else "fallback")
        profile[category]+=1
    result=dict(name=name,corpus=metadata,input_profile=profile,pairs_per_round=count,
        input_sha256=hashlib.sha256(b"".join(struct.pack("<Qh",*row) for row in rows)).hexdigest(),
        rounds=rounds,repetitions=repetitions,calls_per_trial=count*rounds,
        timing={key:distribution(value) for key,value in timings.items()},
        median_speedup=statistics.median(timings["previous"])/statistics.median(timings["fast"]),
        all_checksums_equal=True,trials=trials)
    print(json.dumps(dict(case=name,products=count,speedup=result["median_speedup"],
        previous_ns_per_call=result["timing"]["previous"]["median_seconds"]*1e9/result["calls_per_trial"],
        fast_ns_per_call=result["timing"]["fast"]["median_seconds"]*1e9/result["calls_per_trial"])),flush=True)
    return result

def perform(args):
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(args.build)
    lib=load_module("numeric/float64_pcm16_fast");oracle=load_oracle(args.oracle)
    prepared=load_baseline(args.baseline_build)
    mxcsr=oracle.oracle_pcm16_fast_mxcsr()
    if mxcsr&0xe040 or mxcsr&0x1f80!=0x1f80:raise RuntimeError("invalid hardware environment")
    corpora=[(name,benchmark_pairs(name),{"provenance":"Unchanged deterministic PCM16 scalar corpus"})
             for name in ("audio","wide_normal","fallback")]
    for config in ((44100,48000,2),(48000,8000,2)):
        rows,metadata=phase_rows(prepared,config)
        corpora.append(("native_phase_"+str(config[0])+"_"+str(config[1]),rows,metadata))
    model="unknown"
    if Path("/proc/cpuinfo").exists():
        model=next((line.split(":",1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                    if line.startswith("model name")),"unknown")
    started=datetime.datetime.now(datetime.timezone.utc).isoformat()
    before=list(os.getloadavg()) if hasattr(os,"getloadavg") else None
    measurements=[measure(lib,oracle,name,rows,metadata,args.target_calls,args.repetitions)
                  for name,rows,metadata in corpora]
    receipt=lib.hia_receipt
    result=dict(schema="pipecat.hia.float64-pcm16-fast-benchmark.v1",
        started_utc=started,completed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        environment=dict(platform=platform.platform(),cpu_model=model,logical_cpus=os.cpu_count(),
            machine=platform.machine(),python=platform.python_version(),libc=list(platform.libc_ver()),
            load_before=before,load_after=list(os.getloadavg()) if hasattr(os,"getloadavg") else None),
        timing_lock=str(args.timing_lock.resolve()),timing_lock_mode="exclusive flock held for complete benchmark",
        methodology="Five same-process previous/fast native-call pairs with alternating order; identical test-only Rust driver and checksum; corpora include actual native sinc coefficients and steady-segment PCM samples; allocation/native bank construction/validation excluded; scalar cost and corpus membership do not establish an end-to-end stream speedup",
        native=dict(module=receipt["module"],source_sha256=receipt["source_sha256"],abi_sha256=receipt["abi_sha256"],
            assembled_source_sha256=receipt["assembled_source_sha256"],
            artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"]),
        bank_producer=dict(source_sha256=prepared.hia_receipt["source_sha256"],
            artifact_sha256=prepared.hia_receipt["artifacts"]["shared"]["artifact_sha256"]),
        oracle=dict(source_sha256=oracle.receipt["source_sha256"],
            builder_sha256=oracle.receipt["builder_sha256"],artifact_sha256=oracle.receipt["artifact_sha256"]),
        benchmark_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        support_sources={name:hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
                         for name in ("float64_pcm16_cases.py","sinc_prepared_baseline.py")},
        measurements=measurements)
    args.output.write_text(json.dumps(compact(result),separators=(",",":"),sort_keys=True)+"\n")
    print(json.dumps(dict(output=str(args.output),cases=len(measurements))),flush=True)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",required=True,type=Path)
    parser.add_argument("--oracle",required=True,type=Path)
    parser.add_argument("--baseline-build",required=True,type=Path)
    parser.add_argument("--timing-lock",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    parser.add_argument("--target-calls",type=int,default=524288)
    parser.add_argument("--repetitions",type=int,default=5)
    args=parser.parse_args()
    if args.target_calls<1 or args.repetitions<3:parser.error("positive calls and at least three repetitions required")
    if args.output.exists():parser.error("benchmark output must be a new file")
    print("WAITING_TIMING_LOCK "+str(args.timing_lock),flush=True)
    with args.timing_lock.open("a+b") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        print("TIMING_LOCK_ACQUIRED",flush=True)
        if args.output.exists():raise ValueError("benchmark output appeared while waiting")
        perform(args)
if __name__=="__main__":main()
