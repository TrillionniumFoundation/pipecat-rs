#!/usr/bin/env python3
"""Measure native scalar specialization versus unchanged conversion + multiply.

The independent Rust driver only calls loaded HIA function pointers and folds a
checksum. These measurements are microbenchmarks, not an audio-pipeline claim.
"""
from __future__ import annotations
import argparse
import ctypes as C
import hashlib
import json
import platform
from pathlib import Path
import statistics
import struct
import time
from native import load_module
from build_float64_pcm16_oracle import load as load_oracle,digest
from float64_pcm16_cases import benchmark_pairs

def benchmark(lib,oracle,*,pairs=2048,rounds=512,repeats=5):
    pointers=[C.cast(getattr(lib,name),C.c_void_p) for name in
        ('pc_f64_mul_i16','pc_f64_from_i64','pc_f64_mul')]
    records={}
    for workload in ('audio','wide_normal','fallback'):
        rows=benchmark_pairs(workload,pairs)
        weights=(C.c_uint64*pairs)(*(x[0] for x in rows));samples=(C.c_int16*pairs)(*(x[1] for x in rows))
        def run(mode,n):
            start=time.perf_counter_ns()
            checksum=oracle.oracle_pcm16_benchmark(weights,samples,pairs,n,mode,*pointers)
            return time.perf_counter_ns()-start,checksum
        warm=[run(mode,4)[1] for mode in (0,1)]
        if warm[0]!=warm[1]:raise RuntimeError('native warmup checksums differ')
        times={0:[],1:[]};checksums={0:[],1:[]}
        for repeat in range(repeats):
            for mode in ((0,1) if repeat%2==0 else (1,0)):
                elapsed,checksum=run(mode,rounds);times[mode].append(elapsed);checksums[mode].append(checksum)
        if len(set(checksums[0]+checksums[1]))!=1:raise RuntimeError('native measured checksums differ')
        fast=statistics.median(times[0]);old=statistics.median(times[1]);operations=pairs*rounds
        records[workload]=dict(operations_per_sample=operations,repeats=repeats,
            input_sha256=hashlib.sha256(b''.join(struct.pack('<Qh',*row) for row in rows)).hexdigest(),
            fast_nanoseconds=times[0],old_nanoseconds=times[1],fast_ns_per_operation=fast/operations,
            old_ns_per_operation=old/operations,speedup=old/fast,checksum=hex(checksums[0][0]))
    return dict(schema='pipecat.hia.float64-pcm16-benchmark.v1',workloads=records,
        machine=platform.machine(),system=platform.platform(),python=platform.python_version(),
        cpu=next((line.split(':',1)[1].strip() for line in Path('/proc/cpuinfo').read_text().splitlines()
                  if line.startswith('model name')),'unknown'),
        native_artifact=str(lib.hia_artifact),native_artifact_sha256=digest(lib.hia_artifact),
        native_inputs=lib.hia_receipt['inputs'],native_source_sha256=lib.hia_receipt['source_sha256'],
        oracle_artifact_sha256=oracle.receipt['artifact_sha256'],original_pipecat_pipeline=False,
        scope='Native scalar calls; synthetic audio-range/wide/fallback bit inputs; no Python inside timed loops',
        clock='Python perf_counter_ns around one Rust native-driver invocation')

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--oracle',required=True);parser.add_argument('--output',required=True)
    parser.add_argument('--rounds',type=int,default=512);parser.add_argument('--repeats',type=int,default=5)
    args=parser.parse_args();output=Path(args.output)
    if output.exists():raise ValueError('benchmark output must be new')
    if not 1<=args.rounds<=4096 or not 3<=args.repeats<=15:raise ValueError('invalid benchmark bounds')
    result=benchmark(load_module('numeric/float64_pcm16'),load_oracle(args.oracle),rounds=args.rounds,repeats=args.repeats)
    output.write_text(json.dumps(result,indent=2,sort_keys=True)+'\n')
    print(json.dumps({name:{key:value[key] for key in ('fast_ns_per_operation','old_ns_per_operation','speedup')}
        for name,value in result['workloads'].items()},indent=2))
if __name__=='__main__':main()
