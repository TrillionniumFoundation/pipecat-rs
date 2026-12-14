#!/usr/bin/env python3
"""Observe source-bound direct/cached HIA resource latency in paired process-local calls."""
from __future__ import annotations
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import time
from native import Buffer,HIA_ROOT,load_module

def measure(new,old,pack,rate,repetitions):
    length=old.pc_dtmf_asset_output_bytes(rate)
    needed=new.pc_dtmf_asset_cache_bytes(rate)
    if length>=0x80000000 or needed>=0x80000000:
        raise ValueError("rate outside resource profile")
    cache=Buffer(needed)
    state=Buffer(old.pc_dtmf_asset_state_bytes(rate))
    out_new,out_old,work_new,work_old=Buffer(length),Buffer(length),Buffer(96),Buffer(96)
    def invoke(kind):
        started=time.perf_counter()
        cpu=time.process_time()
        if kind=="cached":
            result=new.pc_dtmf_asset_load_cached(pack.ptr,pack.size,0,rate,
                cache.ptr,cache.size,out_new.ptr,out_new.size,work_new.ptr,work_new.size)
        else:
            result=old.pc_dtmf_asset_load(pack.ptr,pack.size,0,rate,
                state.ptr,state.size,out_old.ptr,out_old.size,work_old.ptr,work_old.size)
        elapsed=time.perf_counter()-started
        cpu_elapsed=time.process_time()-cpu
        if result!=length:raise AssertionError((kind,result,length))
        return dict(kind=kind,wall_seconds=elapsed,process_cpu_seconds=cpu_elapsed)
    observations=[]
    for repetition in range(repetitions):
        pair=[]
        for kind in (("direct","cached") if repetition%2==0 else ("cached","direct")):
            observed=invoke(kind);pair.append(observed)
            print(json.dumps(dict(rate=rate,repetition=repetition,**observed)),flush=True)
        if out_new.bytes()!=out_old.bytes():
            raise AssertionError("phase-cached and direct HIA bytes differ")
        observations.append(pair)
        for item in (pack,cache,state,out_new,out_old,work_new,work_old):item.assert_canaries()
    direct=[x["wall_seconds"] for pair in observations for x in pair if x["kind"]=="direct"]
    cached=[x["wall_seconds"] for pair in observations for x in pair if x["kind"]=="cached"]
    a,b=statistics.median(direct),statistics.median(cached)
    return dict(input_rate=8000,output_rate=rate,key=0,input_pcm_frames=4000,
        output_pcm_frames=length//2,cache_bytes=needed,repetitions=repetitions,
        equal_pcm_bytes=True,pcm_sha256=hashlib.sha256(out_new.bytes()).hexdigest(),
        direct_median_seconds=a,cached_median_seconds=b,ratio_of_medians=a/b,
        input_audio_duration_seconds=0.5,
        observations=observations)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cached-build",required=True,type=Path)
    parser.add_argument("--direct-build",required=True,type=Path)
    parser.add_argument("--rate",type=int,action="append")
    parser.add_argument("--repetitions",type=int,default=3)
    parser.add_argument("--output",required=True,type=Path)
    args=parser.parse_args()
    if args.repetitions<1:parser.error("--repetitions must be positive")
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(args.cached_build)
    new=load_module("audio/dtmf_assets_cached")
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(args.direct_build)
    old=load_module("audio/dtmf_assets")
    raw=(HIA_ROOT/"audio/assets/dtmf.pack").read_bytes()
    pack=Buffer(raw)
    model="unknown"
    info=Path("/proc/cpuinfo")
    if info.exists():
        model=next((line.split(":",1)[1].strip() for line in info.read_text().splitlines()
                    if line.startswith("model name")),"unknown")
    load_before=list(os.getloadavg()) if hasattr(os,"getloadavg") else None
    started=datetime.datetime.now(datetime.timezone.utc).isoformat()
    rows=[measure(new,old,pack,rate,args.repetitions) for rate in (args.rate or [16000,48000])]
    observed=dict(schema="pipecat.hia.sinc-cached-benchmark.v1",
        started_utc=started,completed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        environment=dict(platform=platform.platform(),machine=platform.machine(),cpu_model=model,
            logical_cpus=os.cpu_count(),libc=list(platform.libc_ver()),python=platform.python_version(),
            load_before=load_before,load_after=list(os.getloadavg()) if hasattr(os,"getloadavg") else None),
        methodology="One process, counterbalanced direct/cached pairs; each call includes native full-pack SHA256, selected WAV parse, output decision, cold phase-bank rebuild when enabled, and complete PCM rendering; caller allocations excluded; no streaming or all-platform real-time claim",
        benchmark_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        pack_sha256=hashlib.sha256(raw).hexdigest(),
        native={name:dict(module=lib.hia_receipt["module"],
                source_sha256=lib.hia_receipt["source_sha256"],
                assembled_source_sha256=lib.hia_receipt["assembled_source_sha256"],
                artifact_sha256=lib.hia_receipt["artifacts"]["shared"]["artifact_sha256"])
                for name,lib in (("cached",new),("direct",old))},
        measurements=rows)
    args.output.write_text(json.dumps(observed,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(output=str(args.output),measurements=[
        {k:row[k] for k in ("output_rate","repetitions","cached_median_seconds","direct_median_seconds","ratio_of_medians")}
        for row in rows])),flush=True)

if __name__=="__main__":
    main()
