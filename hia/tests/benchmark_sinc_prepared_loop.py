#!/usr/bin/env python3
"""Pair compact-PCM16 and flattened-loop prepared kernels on complete small-chunk streams."""
from __future__ import annotations
import argparse
import datetime
import fcntl
import hashlib
import json
import os
from pathlib import Path
import platform
from native import load_module
from sinc_prepared_baseline import load_baseline
from benchmark_sinc_prepared_fastadd import run_case
from benchmark_sinc_prepared_stream import native_identity,nanosecond_precision

def measure(args):
    if args.output.exists():raise ValueError("output must be new")
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(args.build)
    new=load_module("audio/sinc_prepared_stream")
    direct=load_module("audio/sinc")
    previous=load_baseline(args.baseline_build,args.baseline_snapshot,profile="pcm16_fast_v1")
    model="unknown"
    if Path("/proc/cpuinfo").exists():
        model=next((line.split(":",1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines()
                    if line.startswith("model name")),"unknown")
    before=list(os.getloadavg()) if hasattr(os,"getloadavg") else None
    started=datetime.datetime.now(datetime.timezone.utc).isoformat()
    configurations=[((8000,rate,1),frames) for rate in (16000,48000) for frames in (40,80,160)]
    configurations.extend([((44100,48000,2),441),((48000,8000,2),480)])
    measurements=[run_case(new,previous,direct,config,frames,args.chunks,args.repetitions)
                  for config,frames in configurations]
    result=dict(schema="pipecat.hia.sinc-prepared-loop-benchmark.v1",
        started_utc=started,completed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        environment=dict(platform=platform.platform(),cpu_model=model,logical_cpus=os.cpu_count(),
            machine=platform.machine(),libc=list(platform.libc_ver()),python=platform.python_version(),
            load_before=before,load_after=list(os.getloadavg()) if hasattr(os,"getloadavg") else None),
        methodology="One process, previous compact-PCM16 prepared and flattened-loop prepared streams paired at every process/flush call with alternating order; native bank init and state attach separately timed for both paths before each repetition; independent states, work and immutable byte-identical native banks; allocation, required-size queries and verification excluded; all native descriptor/state/configuration/owner guards included; unpaced service-time observations, not end-to-end scheduler/device latency; every startup call retained",
        timing_serialization="Seconds rounded to nine decimal places; calculations use original observations",
        timing_lock=dict(path=str(args.timing_lock.resolve()),exclusive_flock_held=True),
        baseline_profile="pcm16_fast_v1",
        benchmark_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        support_sources={name:hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
                         for name in ("sinc_prepared_baseline.py","benchmark_sinc_prepared_fastadd.py",
                                      "benchmark_sinc_prepared_stream.py")},
        native={"fast":native_identity(new),"previous":native_identity(previous),"direct_queries":native_identity(direct)},
        call_columns=["previous_wall_seconds","previous_process_cpu_seconds","fast_wall_seconds",
                      "fast_process_cpu_seconds","output_bytes"],
        call_order="previous,fast when (repetition+call_index) is even; fast,previous otherwise; final call is flush",
        measurements=measurements)
    with args.output.open("x") as target:
        target.write(json.dumps(nanosecond_precision(result),separators=(",",":"),sort_keys=True)+"\n")
    print(json.dumps(dict(output=str(args.output),cases=len(measurements),
        paired_operations=sum(len(t["calls"]) for row in measurements for t in row["observations"]))),flush=True)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",required=True,type=Path)
    parser.add_argument("--baseline-build",required=True,type=Path)
    parser.add_argument("--baseline-snapshot",type=Path)
    parser.add_argument("--output",required=True,type=Path)
    parser.add_argument("--timing-lock",required=True,type=Path)
    parser.add_argument("--chunks",type=int,default=20)
    parser.add_argument("--repetitions",type=int,default=3)
    args=parser.parse_args()
    if args.chunks<1 or args.repetitions<1:parser.error("positive counts required")
    if args.output.exists():raise ValueError("output must be new")
    print("WAITING_TIMING_LOCK "+str(args.timing_lock),flush=True)
    with args.timing_lock.open("a+b") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX)
        print("TIMING_LOCK_ACQUIRED",flush=True)
        measure(args)
if __name__=="__main__":main()
