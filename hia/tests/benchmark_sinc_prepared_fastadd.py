#!/usr/bin/env python3
"""Pair the previous and fast-add prepared kernels on complete small-chunk streams."""
from __future__ import annotations
import argparse
import datetime
import hashlib
import json
import os
from pathlib import Path
import platform
import struct
import time
from native import Buffer,load_module
from sinc_prepared_baseline import load_baseline
from benchmark_sinc_prepared_stream import distribution,native_identity,nanosecond_precision
FILL=0xD3

def run_case(new,previous,direct,config,chunk_frames,chunks,repetitions):
    input_rate,output_rate,channels=config
    values=[((frame*271+channel*10091)%65536)-32768
            for frame in range(chunk_frames*chunks) for channel in range(channels)]
    raw=struct.pack("<"+"h"*len(values),*values)
    width=chunk_frames*channels*2
    incoming=[Buffer(raw[i:i+width]) for i in range(0,len(raw),width)]
    modules={"previous":previous,"fast":new}
    bank_bytes=new.pc_sinc_prepared_bank_bytes(*config)
    if bank_bytes!=previous.pc_sinc_prepared_bank_bytes(*config) or bank_bytes>=0x80000000:
        raise AssertionError("bank size mismatch")
    all_process={name:[] for name in modules};all_flush={name:[] for name in modules}
    trials=[];initializations=[]
    for repetition in range(repetitions):
        states={name:Buffer(direct.pc_sinc_state_bytes(*config),fill=FILL) for name in modules}
        works={name:Buffer(channels*8,fill=FILL) for name in modules}
        banks={name:Buffer(bank_bytes,fill=FILL) for name in modules}
        init={}
        for name in (("previous","fast") if repetition%2==0 else ("fast","previous")):
            module,state,bank=modules[name],states[name],banks[name]
            started=time.perf_counter();cpu=time.process_time()
            status=module.pc_sinc_prepared_bank_init(bank.ptr,bank.size,*config)
            bank_wall=time.perf_counter()-started;bank_cpu=time.process_time()-cpu
            if status:raise AssertionError(("bank init",name,status))
            started=time.perf_counter();cpu=time.process_time()
            status=module.pc_sinc_prepared_attach(state.ptr,state.size,bank.ptr,bank.size)
            attach_wall=time.perf_counter()-started;attach_cpu=time.process_time()-cpu
            if status:raise AssertionError(("state attach",name,status))
            init[name]=dict(bank_init_wall_seconds=bank_wall,bank_init_process_cpu_seconds=bank_cpu,
                           attach_wall_seconds=attach_wall,attach_process_cpu_seconds=attach_cpu)
        initializations.append(init)
        original_bank=banks["previous"].bytes()
        if banks["fast"].bytes()!=original_bank:raise AssertionError("coefficient body mismatch")
        if states["previous"].bytes()!=states["fast"].bytes():raise AssertionError("initial state mismatch")
        emitted={name:bytearray() for name in modules};sequence=[]
        for index,source in enumerate(incoming+[None]):
            flush=source is None;outputs={};observations={}
            input_before=source.bytes() if source is not None else None
            for name in (("previous","fast") if (repetition+index)%2==0 else ("fast","previous")):
                module,state,work,bank=modules[name],states[name],works[name],banks[name]
                needed=(direct.pc_sinc_flush_required(state.ptr,state.size) if flush else
                        direct.pc_sinc_process_required(state.ptr,state.size,source.size))
                if needed>=0x80000000:raise AssertionError(("required",needed))
                output=Buffer(needed,fill=FILL)
                started=time.perf_counter();cpu=time.process_time()
                status=(module.pc_sinc_prepared_flush(state.ptr,state.size,output.ptr,output.size,
                            work.ptr,work.size,bank.ptr,bank.size) if flush else
                        module.pc_sinc_prepared_process(state.ptr,state.size,source.ptr,source.size,
                            output.ptr,output.size,work.ptr,work.size,bank.ptr,bank.size))
                wall=time.perf_counter()-started;cpu_elapsed=time.process_time()-cpu
                if status!=needed:raise AssertionError((name,status,needed))
                outputs[name]=output.bytes();emitted[name].extend(outputs[name])
                (all_flush if flush else all_process)[name].append(wall)
                observations[name]=(wall,cpu_elapsed,status)
                if bank.bytes()!=original_bank:raise AssertionError("immutable bank changed")
                for item in (state,output,work,bank):item.assert_canaries()
            if outputs["previous"]!=outputs["fast"]:raise AssertionError("PCM mismatch")
            if states["previous"].bytes()!=states["fast"].bytes():raise AssertionError("state mismatch")
            if works["previous"].bytes()!=works["fast"].bytes():raise AssertionError("work mismatch")
            if source is not None:
                if source.bytes()!=input_before:raise AssertionError("input changed")
                source.assert_canaries()
            a,b=observations["previous"],observations["fast"]
            sequence.append([a[0],a[1],b[0],b[1],b[2]])
        if emitted["previous"]!=emitted["fast"]:raise AssertionError("complete stream mismatch")
        trials.append(dict(repetition=repetition,preparation=init,calls=sequence,
            pcm_sha256=hashlib.sha256(emitted["fast"]).hexdigest(),
            output_pcm_frames=len(emitted["fast"])//(2*channels)))
    process={name:distribution(values) for name,values in all_process.items()}
    flush={name:distribution(values) for name,values in all_flush.items()}
    nominal=chunk_frames/input_rate
    result=dict(input_rate=input_rate,output_rate=output_rate,channels=channels,
        chunk_frames=chunk_frames,chunk_duration_seconds=nominal,chunks_per_stream=chunks,
        repetitions=repetitions,bank_bytes=bank_bytes,process=process,flush=flush,
        preparation={name:{field:distribution([row[name][field] for row in initializations])
                          for field in initializations[0][name]} for name in modules},
        process_calls_over_chunk_duration={name:sum(x>nominal for x in values)
                                         for name,values in all_process.items()},
        process_median_speedup=process["previous"]["median_seconds"]/process["fast"]["median_seconds"],
        all_pcm_state_and_work_exact=True,all_banks_identical_and_immutable=True,observations=trials)
    print(json.dumps(dict(config=config,chunk_frames=chunk_frames,
        previous_p50=process["previous"]["median_seconds"],fast_p50=process["fast"]["median_seconds"],
        fast_p95=process["fast"]["p95_nearest_rank_seconds"],fast_max=process["fast"]["maximum_seconds"],
        speedup=result["process_median_speedup"],over_duration=result["process_calls_over_chunk_duration"])),flush=True)
    return result

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--build",required=True,type=Path)
    parser.add_argument("--baseline-build",required=True,type=Path)
    parser.add_argument("--baseline-snapshot",type=Path)
    parser.add_argument("--output",required=True,type=Path)
    parser.add_argument("--chunks",type=int,default=20)
    parser.add_argument("--repetitions",type=int,default=3)
    args=parser.parse_args()
    if args.chunks<1 or args.repetitions<1:parser.error("positive counts required")
    os.environ["PIPECAT_HIA_BUILD_DIR"]=str(args.build)
    new=load_module("audio/sinc_prepared_stream");direct=load_module("audio/sinc")
    previous=load_baseline(args.baseline_build,args.baseline_snapshot)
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
    result=dict(schema="pipecat.hia.sinc-prepared-fastadd-benchmark.v1",
        started_utc=started,completed_utc=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        environment=dict(platform=platform.platform(),cpu_model=model,logical_cpus=os.cpu_count(),
            machine=platform.machine(),libc=list(platform.libc_ver()),python=platform.python_version(),
            load_before=before,load_after=list(os.getloadavg()) if hasattr(os,"getloadavg") else None),
        methodology="One process, previous/fast-add prepared streams paired at every process/flush call with alternating order; native bank init and state attach separately timed for both paths before each repetition; independent states, work and immutable byte-identical native banks; allocation, required-size queries and verification excluded; all native descriptor/state/configuration/owner guards included; unpaced service-time observations, not end-to-end scheduler/device latency; every startup call retained",
        timing_serialization="Seconds rounded to nine decimal places; calculations use original observations",
        benchmark_script_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        support_sources={name:hashlib.sha256(Path(__file__).with_name(name).read_bytes()).hexdigest()
                         for name in ("sinc_prepared_baseline.py","benchmark_sinc_prepared_stream.py")},
        native={"fast":native_identity(new),"previous":native_identity(previous),"direct_queries":native_identity(direct)},
        call_columns=["previous_wall_seconds","previous_process_cpu_seconds","fast_wall_seconds",
                      "fast_process_cpu_seconds","output_bytes"],
        call_order="previous,fast when (repetition+call_index) is even; fast,previous otherwise; final call is flush",
        measurements=measurements)
    args.output.write_text(json.dumps(nanosecond_precision(result),separators=(",",":"),sort_keys=True)+"\n")
    print(json.dumps(dict(output=str(args.output),cases=len(measurements),
        paired_operations=sum(len(t["calls"]) for row in measurements for t in row["observations"]))),flush=True)
if __name__=="__main__":main()
