"""Periodic native sinc streaming with exact frozen-owner state transitions."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest
from native import Buffer,load_module
import build_sinc_oracle as original
from generate_sinc_golden import observe_case
from test_sinc_native import Resampler,MAX_TOTAL
from test_sinc_cached_native import controls

ERROR=0x80000000
FRAME,SMALL,RATE,CHANNELS,RATIO,PROFILE,STATE=[ERROR+i for i in range(1,8)]
EXTENT=1<<20
FILL=0xD3
DATA=Path(__file__).with_name("data")/"sinc_original_golden.json"

def pcm(values):
    return struct.pack("<"+"h"*len(values),*values)

def samples(raw):
    return struct.unpack("<"+"h"*(len(raw)//2),raw)

class CachedModule:
    def __init__(self,native,direct,cache):
        self.native,self.direct,self.cache=native,direct,cache
    def __getattr__(self,name):
        return getattr(self.direct,name)
    def pc_sinc_process(self,*arguments):
        return self.native.pc_sinc_cached_stream_process(*arguments,self.cache.ptr,self.cache.size)
    def pc_sinc_flush(self,*arguments):
        return self.native.pc_sinc_cached_stream_flush(*arguments,self.cache.ptr,self.cache.size)

class CachedResampler(Resampler):
    def __init__(self,native,direct,config,cache_capacity=None):
        self.plan=native.pc_sinc_cached_stream_cache_bytes(*config[:2])
        if self.plan>=ERROR:raise AssertionError("invalid cached test configuration")
        size=self.plan+13 if cache_capacity is None else cache_capacity
        self.cache=Buffer(bytes((i*37+19)%256 for i in range(size)))
        self.adapter=CachedModule(native,direct,self.cache)
        super().__init__(self.adapter,config)
    def operation(self,operation,raw=b""):
        before=self.cache.bytes()
        status,output=super().operation(operation,raw)
        used=self.plan if (operation!="reset" and status>0 and status<ERROR
                          and self.plan>0 and self.cache.size>=self.plan) else 0
        assert self.cache.bytes()[used:]==before[used:]
        self.cache.assert_canaries()
        return status,output

class SincCachedStreamNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native=load_module("audio/sinc_cached_stream")
        cls.direct=load_module("audio/sinc")
        controls()
        cls.rows=json.loads(DATA.read_text())["cases"]
        path=os.environ.get("PIPECAT_SINC_CACHED_STREAM_ORACLE")
        cls.oracle=original.load(path) if path else None
        cls.live_operations=cls.compared=cls.max_error=cls.exact_operations=0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(sinc_cached_stream_live_original=cls.oracle is not None,
              live_original_operations=cls.live_operations,compared_original_samples=cls.compared,
              max_pcm_lsb_error=cls.max_error,direct_hia_exact_operations=cls.exact_operations,
              mandatory_original_cases=len(cls.rows),mandatory_original_steps=sum(len(r["steps"]) for r in cls.rows)),
              sort_keys=True),flush=True)

    def close(self,actual,expected):
        self.assertEqual(len(actual),len(expected))
        maximum=max((abs(a-b) for a,b in zip(samples(actual),samples(expected))),default=0)
        self.assertLessEqual(maximum,1)
        type(self).max_error=max(type(self).max_error,maximum)
        type(self).compared+=len(actual)//2

    def compare_step(self,cached,direct,op,raw=b"",expected=None):
        a=cached.operation(op,raw);b=direct.operation(op,raw)
        self.assertEqual(a,b,(cached.config,op,len(raw)))
        self.assertEqual(cached.snapshot(),direct.snapshot())
        self.assertEqual(cached.state.bytes(),direct.state.bytes())
        self.assertEqual(cached.work.bytes(),direct.work.bytes())
        type(self).exact_operations+=1
        if expected is not None:
            self.assertEqual(a[0],expected["status"])
            self.close(a[1],bytes.fromhex(expected["output"]))
            self.assertEqual(cached.snapshot().hex(),expected["snapshot"])
        return a

    def test_01_all_original_stream_lifecycle_scenarios_and_fresh_rust(self):
        self.assertEqual(len(self.rows),124)
        self.assertEqual(sum(len(row["steps"]) for row in self.rows),609)
        for row in self.rows:
            if self.oracle:
                definition={key:row[key] for key in ("label","config","metadata")}
                definition["steps"]=[{key:value for key,value in s.items() if key in ("op","input")} for s in row["steps"]]
                self.assertEqual(observe_case(self.oracle,definition),row)
                type(self).live_operations+=len(row["steps"])
            cached=CachedResampler(self.native,self.direct,tuple(row["config"]))
            direct=Resampler(self.direct,tuple(row["config"]))
            self.assertEqual(cached.snapshot().hex(),row["initial"])
            for index,step in enumerate(row["steps"]):
                with self.subTest(case=row["label"],step=index):
                    self.compare_step(cached,direct,step["op"],bytes.fromhex(step.get("input","")),step)

    def test_02_byte_fragmentation_cache_rebuild_and_direct_fallback(self):
        rng=random.Random(0x5CC570EA)
        for config in ((8000,16000,2),(48000,8000,3),(44100,48000,2)):
            raw=pcm([rng.randrange(-32768,32768) for _ in range(117*config[2])])
            baseline=None
            for width in (1,3,127,320):
                cached=CachedResampler(self.native,self.direct,config)
                direct=Resampler(self.direct,config)
                result=bytearray()
                for start in range(0,len(raw),width):
                    # Native must rebuild each used bank; hostile prior scratch is ignored.
                    if cached.cache.size:
                        C.memset(cached.cache.ptr,0xA5 if start%2 else 0xFF,cached.cache.size)
                    result.extend(self.compare_step(cached,direct,"process",raw[start:start+width])[1])
                result.extend(self.compare_step(cached,direct,"flush")[1])
                if baseline is None:baseline=bytes(result)
                self.assertEqual(bytes(result),baseline)
        for config in ((8000,16000,2),(48000,8000,1),(8000,8001,2),
                       (0xffffffff,0xfffffffe,1)):
            plan=self.native.pc_sinc_cached_stream_cache_bytes(*config[:2])
            raw=pcm([rng.randrange(-32768,32768) for _ in range(149*config[2])])
            for capacity in sorted({0,1,max(0,plan-1),plan+13}):
                cached=CachedResampler(self.native,self.direct,config,capacity)
                direct=Resampler(self.direct,config)
                for start in range(0,len(raw),71):
                    self.compare_step(cached,direct,"process",raw[start:start+71])
                self.compare_step(cached,direct,"flush")

    def test_03_backpressure_flush_recovery_and_zero_output_calls(self):
        for config in ((8000,16000,2),(48000,8000,3),(8000,8001,1),(8000,8000,2)):
            cached=CachedResampler(self.native,self.direct,config)
            direct=Resampler(self.direct,config)
            raw=pcm([((n*1871)%65536)-32768 for n in range(250*config[2])])
            source=Buffer(raw)
            required=self.direct.pc_sinc_process_required(cached.state.ptr,cached.state.size,len(raw))
            self.assertGreater(required,0)
            failures=[(required-1,config[2]*8)]
            if config[0]!=config[1]:failures.append((required,config[2]*8-1))
            for output_size,work_size in failures:
                output=Buffer(output_size,fill=FILL);work=Buffer(work_size,fill=FILL)
                before=[b.bytes() for b in (cached.state,source,output,work,cached.cache)]
                status=self.native.pc_sinc_cached_stream_process(cached.state.ptr,cached.state.size,
                    source.ptr,source.size,output.ptr,output.size,work.ptr,work.size,cached.cache.ptr,cached.cache.size)
                self.assertEqual(status,SMALL)
                self.assertEqual([b.bytes() for b in (cached.state,source,output,work,cached.cache)],before)
                for b in (output,work):b.assert_canaries()
            self.compare_step(cached,direct,"process",raw)
            required=self.direct.pc_sinc_flush_required(cached.state.ptr,cached.state.size)
            if required:
                output,work=Buffer(required-1,fill=FILL),Buffer(config[2]*8,fill=FILL)
                before=[b.bytes() for b in (cached.state,output,work,cached.cache)]
                status=self.native.pc_sinc_cached_stream_flush(cached.state.ptr,cached.state.size,
                    output.ptr,output.size,work.ptr,work.size,cached.cache.ptr,cached.cache.size)
                self.assertEqual(status,SMALL)
                self.assertEqual([b.bytes() for b in (cached.state,output,work,cached.cache)],before)
            self.compare_step(cached,direct,"flush")
            self.compare_step(cached,direct,"process",raw[:1])
            self.assertEqual(self.compare_step(cached,direct,"flush")[0],FRAME)
            self.compare_step(cached,direct,"process",raw[1:2*config[2]])
            self.compare_step(cached,direct,"flush")
            self.compare_step(cached,direct,"process",raw[:-1])
            self.compare_step(cached,direct,"reset")
            self.compare_step(cached,direct,"flush")
            self.compare_step(cached,direct,"process",raw)
            self.compare_step(cached,direct,"flush")
        owner=CachedResampler(self.native,self.direct,(8000,16000,1))
        before=owner.cache.bytes()
        self.assertEqual(self.native.pc_sinc_cached_stream_process(owner.state.ptr,owner.state.size,
            None,0,None,0,None,0,owner.cache.ptr,owner.cache.size),0)
        self.assertEqual(self.native.pc_sinc_cached_stream_flush(owner.state.ptr,owner.state.size,
            None,0,None,0,owner.cache.ptr,owner.cache.size),0)
        self.assertEqual(owner.cache.bytes(),before)

    def test_04_corrupt_state_and_extent_refusal_is_atomic(self):
        owner=CachedResampler(self.native,self.direct,(8000,16000,2))
        edits={0:0,8:0,16:1<<32,24:65,32:0x7ff8000000000000,40:0,48:1,
               56:1,64:1,72:MAX_TOTAL+1,80:1,88:1,96:1,104:1,112:4,120:0,128:1,136:1}
        raws=[]
        for at,value in edits.items():
            raw=bytearray(owner.state.bytes());struct.pack_into("<Q",raw,at,value);raws.append(bytes(raw))
        raws.extend((b"",owner.state.bytes()[:143],owner.state.bytes()[:owner.extent-1]))
        for raw in raws:
            state,source,output,work,cache=Buffer(raw),Buffer(b"\0\0"),Buffer(4096,fill=FILL),Buffer(16,fill=FILL),Buffer(1200,fill=FILL)
            before=[b.bytes() for b in (state,source,output,work,cache)]
            self.assertEqual(self.native.pc_sinc_cached_stream_process(state.ptr,state.size,
                source.ptr,source.size,output.ptr,output.size,work.ptr,work.size,cache.ptr,cache.size),STATE)
            self.assertEqual(self.native.pc_sinc_cached_stream_flush(state.ptr,state.size,
                output.ptr,output.size,work.ptr,work.size,cache.ptr,cache.size),STATE)
            self.assertEqual([b.bytes() for b in (state,source,output,work,cache)],before)
            for b in (state,source,output,work,cache):b.assert_canaries()
        up=CachedResampler(self.native,self.direct,(1,64,1))
        source,output=Buffer(EXTENT),Buffer(EXTENT,fill=FILL)
        needed=self.direct.pc_sinc_process_required(up.state.ptr,up.state.size,source.size)
        self.assertGreater(needed,EXTENT);self.assertLess(needed,ERROR)
        before=[b.bytes() for b in (up.state,source,output,up.work,up.cache)]
        self.assertEqual(self.native.pc_sinc_cached_stream_process(up.state.ptr,up.state.size,
            source.ptr,source.size,output.ptr,output.size,up.work.ptr,up.work.size,up.cache.ptr,up.cache.size),SMALL)
        self.assertEqual([b.bytes() for b in (up.state,source,output,up.work,up.cache)],before)

    def test_05_all_owner_alias_null_wrap_and_extent_guards(self):
        owner=CachedResampler(self.native,self.direct,(8000,16000,1))
        source,output=Buffer(pcm([111]*100)),Buffer(4096,fill=FILL)
        sets=[
            (self.native.pc_sinc_cached_stream_process,
             [owner.state.ptr,owner.state.size,source.ptr,source.size,output.ptr,output.size,
              owner.work.ptr,owner.work.size,owner.cache.ptr,owner.cache.size],(0,2,4,6,8)),
            (self.native.pc_sinc_cached_stream_flush,
             [owner.state.ptr,owner.state.size,output.ptr,output.size,
              owner.work.ptr,owner.work.size,owner.cache.ptr,owner.cache.size],(0,2,4,6))]
        before=[b.bytes() for b in (owner.state,source,output,owner.work,owner.cache)]
        for function,base,positions in sets:
            cases=[]
            for at in positions:
                a=list(base);a[at+1]=EXTENT+1;cases.append((1,a))
                a=list(base);a[at]=None;a[at+1]=1;cases.append((2,a))
                a=list(base);a[at]=C.c_void_p((1<<64)-16);a[at+1]=32;cases.append((3,a))
            for i,left in enumerate(positions):
                for right in positions[i+1:]:
                    a=list(base);a[right]=a[left];a[right+1]=1;cases.append((4,a))
            for error,arguments in cases:
                self.assertEqual(function(*arguments),error<<32)
                self.assertEqual([b.bytes() for b in (owner.state,source,output,owner.work,owner.cache)],before)
        for b in (owner.state,source,output,owner.work,owner.cache):b.assert_canaries()

    def test_06_unaligned_state_input_output_work_and_cache(self):
        config=(8000,16000,2)
        raw=pcm([((i*8719)%65536)-32768 for i in range(103*2)])
        expected=CachedResampler(self.native,self.direct,config)
        first=expected.operation("process",raw)[1]
        tail=expected.operation("flush")[1]
        extent=self.direct.pc_sinc_state_bytes(*config)
        plan=self.native.pc_sinc_cached_stream_cache_bytes(*config[:2])
        sizes=[extent,len(raw),len(first)+len(tail),16,plan]
        owners=[C.create_string_buffer(bytes([FILL])*(n+2)) for n in sizes]
        pointers=[C.c_void_p(C.addressof(item)+1) for item in owners]
        C.memmove(pointers[1],raw,len(raw))
        self.assertEqual(self.direct.pc_sinc_init(pointers[0],sizes[0],*config),0)
        status=self.native.pc_sinc_cached_stream_process(pointers[0],sizes[0],
            pointers[1],sizes[1],pointers[2],sizes[2],pointers[3],sizes[3],pointers[4],sizes[4])
        self.assertEqual(status,len(first));self.assertEqual(owners[2].raw[1:1+status],first)
        tail_pointer=C.c_void_p(pointers[2].value+status)
        self.assertEqual(self.native.pc_sinc_cached_stream_flush(pointers[0],sizes[0],
            tail_pointer,sizes[2]-status,pointers[3],sizes[3],pointers[4],sizes[4]),len(tail))
        self.assertEqual(owners[2].raw[1:1+sizes[2]],first+tail)
        self.assertEqual(owners[0].raw[1:1+extent],expected.state.bytes()[:extent])
        self.assertEqual(owners[3].raw[1:17],expected.work.bytes()[:16])
        for owner,size in zip(owners,sizes):
            self.assertEqual(owner.raw[0],FILL);self.assertEqual(owner.raw[size+1],FILL)

    def test_07_large_counters_retirement_and_repeated_streams(self):
        for i,o in ((1,64),(64,1),(0xffffffff,0xfffffffe)):
            cached=CachedResampler(self.native,self.direct,(i,o,1))
            direct=Resampler(self.direct,(i,o,1))
            raw=bytearray(cached.state.bytes())
            radius,capacity=struct.unpack_from("<QQ",raw,40)
            total=MAX_TOTAL
            nxt=((total-radius)*o+i-1)//i
            center,remainder=divmod(nxt*i,o)
            base=min(max(center-radius,0),total-1)
            for at,value in ((56,base%capacity),(64,base),(72,total),(80,nxt),(88,center),(96,remainder),(104,1)):
                struct.pack_into("<Q",raw,at,value)
            cached.state=Buffer(raw);direct.state=Buffer(raw)
            self.compare_step(cached,direct,"process")
            self.assertEqual(self.compare_step(cached,direct,"process",b"\0\0")[0],PROFILE)
            self.compare_step(cached,direct,"flush")
        for config in ((8000,16000,2),(48000,8000,2)):
            cached=CachedResampler(self.native,self.direct,config)
            direct=Resampler(self.direct,config)
            for stream in range(3):
                for index in range(24):
                    raw=pcm([((stream*7187+index*119+i*137)%65536)-32768 for i in range(97*2)])
                    self.compare_step(cached,direct,"process",raw)
                    words=struct.unpack("<14Q",cached.snapshot()[:112])
                    self.assertLessEqual(words[6],2*words[5]+1)
                self.compare_step(cached,direct,"flush")
                self.assertEqual(struct.unpack("<14Q",cached.snapshot()[:112])[6:],(0,)*8)

    def test_08_direct_native_source_receipt(self):
        claims=self.native.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for field in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[field])

if __name__=="__main__":
    unittest.main()
