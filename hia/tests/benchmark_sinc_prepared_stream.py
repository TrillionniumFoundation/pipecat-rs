#!/usr/bin/env python3
"""Measure native bank preparation separately from immutable-bank streaming call latency."""
from __future__ import annotations
import argparse
import datetime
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

FILL=0xD3

def nanosecond_precision(value):
    if isinstance(value,float):return round(value,9)
    if isinstance(value,list):return [nanosecond_precision(item) for item in value]
    if isinstance(value,dict):return {key:nanosecond_precision(item) for key,item in value.items()}
    return value

def distribution(values):
    ordered=sorted(values)
    return dict(count=len(values),median_seconds=statistics.median(values),
        p95_nearest_rank_seconds=ordered[math.ceil(0.95*len(values))-1],
        maximum_seconds=max(values),minimum_seconds=min(values))

def native_identity(lib):
    r=lib.hia_receipt
    return dict(module=r["module"],source_sha256=r["source_sha256"],
        assembled_source_sha256=r["assembled_source_sha256"],
        artifact_sha256=r["artifacts"]["shared"]["artifact_sha256"])

def run_case(new,old,config,chunk_frames,chunks,repetitions):
    input_rate,output_rate,channels=config
    samples=[((frame*271+channel*10091)%65536)-32768
             for frame in range(chunk_frames*chunks) for channel in range(channels)]
    raw=struct.pack("<"+"h"*len(samples),*samples)
    width=chunk_frames*channels*2
    incoming=[Buffer(raw[i:i+width]) for i in range(0,len(raw),width)]
    bank_bytes=new.pc_sinc_prepared_bank_bytes(*config)
    if bank_bytes>=0x80000000:raise ValueError("invalid benchmark rate pair")
    all_process={"direct":[],"prepared":[]}
    all_flush={"direct":[],"prepared":[]}
    trials=[]
    initializations=[]
    for repetition in range(repetitions):
        states={name:Buffer(old.pc_sinc_state_bytes(*config),fill=FILL) for name in ("direct","prepared")}
        works={name:Buffer(channels*8,fill=FILL) for name in states}
        bank=Buffer(bank_bytes,fill=FILL)
        started=time.perf_counter();cpu=time.process_time()
        status=new.pc_sinc_prepared_bank_init(bank.ptr,bank.size,*config)
        bank_wall=time.perf_counter()-started;bank_cpu=time.process_time()-cpu
        if status:raise AssertionError(("bank init",status))
        immutable_bank=bank.bytes()
        state=states["direct"]
        if old.pc_sinc_init(state.ptr,state.size,*config)!=0:raise AssertionError("direct init")
        state=states["prepared"]
        started=time.perf_counter();cpu=time.process_time()
        status=new.pc_sinc_prepared_attach(state.ptr,state.size,bank.ptr,bank.size)
        attach_wall=time.perf_counter()-started;attach_cpu=time.process_time()-cpu
        if status:raise AssertionError(("attach",status))
        if states["direct"].bytes()!=states["prepared"].bytes():raise AssertionError("initial state mismatch")
        initializations.append(dict(bank_init_wall_seconds=bank_wall,bank_init_process_cpu_seconds=bank_cpu,
                                    attach_wall_seconds=attach_wall,attach_process_cpu_seconds=attach_cpu))
        emitted={name:bytearray() for name in states}
        sequence=[]
        for index,source in enumerate(incoming+[None]):
            flush=source is None
            outputs={}
            observations=[]
            for name in (("direct","prepared") if (repetition+index)%2==0 else ("prepared","direct")):
                state,work=states[name],works[name]
                needed=(old.pc_sinc_flush_required(state.ptr,state.size) if flush
                        else old.pc_sinc_process_required(state.ptr,state.size,source.size))
                if needed>=0x80000000:raise AssertionError(("required",needed))
                output=Buffer(needed,fill=FILL)
                started=time.perf_counter()
                cpu=time.process_time()
                if name=="direct":
                    status=(old.pc_sinc_flush(state.ptr,state.size,output.ptr,output.size,work.ptr,work.size)
                            if flush else old.pc_sinc_process(state.ptr,state.size,source.ptr,source.size,
                                output.ptr,output.size,work.ptr,work.size))
                else:
                    status=(new.pc_sinc_prepared_flush(state.ptr,state.size,
                                output.ptr,output.size,work.ptr,work.size,bank.ptr,bank.size)
                            if flush else new.pc_sinc_prepared_process(state.ptr,state.size,
                                source.ptr,source.size,output.ptr,output.size,work.ptr,work.size,bank.ptr,bank.size))
                wall=time.perf_counter()-started
                cpu_elapsed=time.process_time()-cpu
                if status!=needed:raise AssertionError((name,status,needed))
                outputs[name]=output.bytes();emitted[name].extend(outputs[name])
                (all_flush if flush else all_process)[name].append(wall)
                observations.append(dict(kind=name,operation="flush" if flush else "process",
                    index=index,output_bytes=status,wall_seconds=wall,process_cpu_seconds=cpu_elapsed))
                output.assert_canaries();state.assert_canaries();work.assert_canaries();bank.assert_canaries()
            if bank.bytes()!=immutable_bank:raise AssertionError("prepared bank mutated")
            if outputs["direct"]!=outputs["prepared"]:raise AssertionError("PCM mismatch")
            if states["direct"].bytes()!=states["prepared"].bytes():raise AssertionError("state mismatch")
            if works["direct"].bytes()!=works["prepared"].bytes():raise AssertionError("work mismatch")
            if source is not None:source.assert_canaries()
            sequence.append(observations)
        if emitted["direct"]!=emitted["prepared"]:raise AssertionError("complete stream mismatch")
        packed=[]
        for pair in sequence:
            direct=next(x for x in pair if x["kind"]=="direct")
            prepared=next(x for x in pair if x["kind"]=="prepared")
            packed.append([direct["wall_seconds"],direct["process_cpu_seconds"],
                           prepared["wall_seconds"],prepared["process_cpu_seconds"],prepared["output_bytes"]])
        trials.append(dict(repetition=repetition,pcm_sha256=hashlib.sha256(emitted["prepared"]).hexdigest(),
            output_pcm_frames=len(emitted["prepared"])//(2*channels),preparation=initializations[-1],calls=packed))
        print(json.dumps(dict(config=config,chunk_frames=chunk_frames,repetition=repetition,
            bank_init_seconds=bank_wall,attach_seconds=attach_wall,
            direct_total_seconds=sum(x["wall_seconds"] for pair in sequence for x in pair if x["kind"]=="direct"),
            prepared_total_seconds=sum(x["wall_seconds"] for pair in sequence for x in pair if x["kind"]=="prepared"))),flush=True)
    process={name:distribution(values) for name,values in all_process.items()}
    flush={name:distribution(values) for name,values in all_flush.items()}
    nominal=chunk_frames/input_rate
    return dict(input_rate=input_rate,output_rate=output_rate,channels=channels,
        chunk_frames=chunk_frames,chunk_duration_seconds=nominal,chunks_per_stream=chunks,
        repetitions=repetitions,bank_bytes=bank_bytes,
        preparation={field:distribution([row[field] for row in initializations]) for field in initializations[0]},
        process=process,flush=flush,
        prepared_process_calls_over_chunk_duration=sum(x>nominal for x in all_process["prepared"]),
        process_median_speedup=process["direct"]["median_seconds"]/process["prepared"]["median_seconds"],
        all_pcm_state_and_work_exact=True,bank_unchanged_during_stream=True,observations=trials)

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",required=True,type=Path)
    parser.add_argument("--output",required=True,type=Path)
    parser.add_argument("--chunks",type=int,default=20)
    parser.add_argument("--repetitions",type=int,default=3)
    args=parser.parse_args()
    if args.chunks<1 or args.repetitions<1:parser.error("positive chunks/repetitions required")
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(args.build)
    new=load_module("audio/sinc_prepared_stream");old=load_module("audio/sinc")
    model="unknown"
    if Path("/proc/cpuinfo").exists():
        model=next((x.split(":",1)[1].strip() for x in Path("/proc/cpuinfo").read_text().splitlines()
                    if x.startswith("model name")),"unknown")
    before=list(os.getloadavg()) if hasattr(os,"getloadavg") else None
    started=datetime.datetime.now(datetime.timezone.utc).isoformat()
    configurations=[((8000,rate,1),frames) for rate in (16000,48000) for frames in (40,80,160)]
    configurations.extend([((44100,48000,2),441),((48000,8000,2),480)])
    measurements=[run_case(new,old,config,frames,args.chunks,args.repetitions) for config,frames in configurations]
    result=dict(schema="pipecat.hia.sinc-prepared-stream-benchmark.v1",
        started_utc=started,completed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        environment=dict(platform=platform.platform(),cpu_model=model,logical_cpus=os.cpu_count(),
            machine=platform.machine(),libc=list(platform.libc_ver()),python=platform.python_version(),
            load_before=before,load_after=list(os.getloadavg()) if hasattr(os,"getloadavg") else None),
        methodology="One process, per-chunk direct/prepared pairs with alternating order and independent states; native bank initialization and native state attachment timed separately before each repetition; immutable native-generated bank reused for all process/flush calls; per-call state, descriptor/configuration and extent checks included in measured prepared calls; allocations, size queries and verification excluded; unpaced service-time observations, not end-to-end scheduling latency; all process calls including startup and separate flush calls retained; no amortization of preparation into steady-state samples",
        timing_serialization="Seconds rounded to nine decimal places in JSON; calculations use original observations",
        benchmark_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        native={"prepared":native_identity(new),"direct":native_identity(old)},
        call_columns=["direct_wall_seconds","direct_process_cpu_seconds","prepared_wall_seconds","prepared_process_cpu_seconds","output_bytes"],
        call_order="direct,prepared when (repetition+call_index) is even; prepared,direct otherwise; final call is flush",
        measurements=measurements)
    args.output.write_text(json.dumps(nanosecond_precision(result),separators=(",",":"),sort_keys=True)+"\n")
    print(json.dumps(dict(output=str(args.output),cases=[
        dict(input_rate=r["input_rate"],output_rate=r["output_rate"],channels=r["channels"],
             chunk_frames=r["chunk_frames"],bank_init_p50=r["preparation"]["bank_init_wall_seconds"]["median_seconds"],
             attach_p50=r["preparation"]["attach_wall_seconds"]["median_seconds"],prepared_p50=r["process"]["prepared"]["median_seconds"],
             prepared_p95=r["process"]["prepared"]["p95_nearest_rank_seconds"],
             prepared_max=r["process"]["prepared"]["maximum_seconds"],
             speedup=r["process_median_speedup"],
             prepared_calls_over_duration=r["prepared_process_calls_over_chunk_duration"])
        for r in measurements])),flush=True)

if __name__=="__main__":
    main()
