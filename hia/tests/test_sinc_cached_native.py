"""Bounded native phase cache against original Rust and the frozen direct HIA."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import math
import os
from pathlib import Path
import random
import struct
import unittest
from native import Buffer,HIA_ROOT,load_module
import build_sinc_cached_oracle as original
import build_sinc_oracle as golden_original
from generate_sinc_golden import cases as golden_definitions
from test_sinc_native import Resampler

ERROR=0x80000000
FRAME,SMALL,RATE,CHANNELS,RATIO,PROFILE=[ERROR+i for i in range(1,7)]
EXTENT=1<<20
FILL=0xD3
DATA=Path(__file__).with_name("data")/"sinc_original_golden.json"
RECEIPT=DATA.with_name("sinc_original_golden.receipt.json")
GOLDEN_SHA="ae9a9d8959e412e0fdc7fdecdc1d96db2ec5357238c71ca7fa11eea2281726b4"

def bits(value):
    return struct.unpack("<Q",struct.pack("<d",value))[0]

def pcm(values):
    return struct.pack("<"+"h"*len(values),*values)

def samples(raw):
    return struct.unpack("<"+"h"*(len(raw)//2),raw)

def controls():
    if golden_original.digest(DATA)!=GOLDEN_SHA:
        raise AssertionError("actual-original resampler fixture changed")
    fixture=json.loads(DATA.read_text())
    receipt=json.loads(RECEIPT.read_text())
    if (receipt["golden_sha256"]!=GOLDEN_SHA
        or receipt["original_sources"]!=golden_original.source_hashes()
        or receipt["adapter_sha256"]!=golden_original.digest(golden_original.ADAPTER)
        or receipt["builder_sha256"]!=golden_original.digest(golden_original.__file__)
        or receipt["recorder_sha256"]!=golden_original.digest(DATA.parents[1]/"generate_sinc_golden.py")
        or receipt["oracle"]["original_sources"]!=receipt["original_sources"]
        or receipt["oracle"]["production_dependency"] is not False
        or receipt["oracle"]["rust_release"]!=original.RELEASE):
        raise AssertionError("original resampler controls are stale")
    for definition,recorded in zip(golden_definitions(),fixture["cases"]):
        plain={key:recorded[key] for key in ("label","config","metadata")}
        plain["steps"]=[{key:value for key,value in step.items() if key in ("op","input")} for step in recorded["steps"]]
        if plain!=definition:raise AssertionError("retained resampler case inventory changed")
    if len(fixture["cases"])!=124:raise AssertionError("original control inventory incomplete")
    return [row for row in fixture["cases"] if row["metadata"].get("family")!="lifecycle"]

class SincCachedNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("audio/sinc_cached")
        cls.direct=load_module("audio/sinc")
        cls.rows=controls()
        path=os.environ.get("PIPECAT_SINC_CACHED_ORACLE")
        cls.oracle=original.load(path) if path else None
        cls.paired=cls.compared=cls.max_error=cls.byte_exact=0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(sinc_cached_live_original=cls.oracle is not None,
              paired_original_calls=cls.paired,compared_original_samples=cls.compared,
              max_pcm_lsb_error=cls.max_error,direct_hia_exact_cases=cls.byte_exact,
              mandatory_original_cases=len(cls.rows)),sort_keys=True),flush=True)

    def close(self,actual,expected):
        self.assertEqual(len(actual),len(expected))
        maximum=max((abs(a-b) for a,b in zip(samples(actual),samples(expected))),default=0)
        self.assertLessEqual(maximum,1)
        type(self).max_error=max(type(self).max_error,maximum)
        type(self).compared+=len(actual)//2

    def run_case(self,raw,config,*,cache_size=None,capacity=None,expected=None,direct=False,live=True):
        source=Buffer(raw)
        needed=self.lib.pc_sinc_cached_output_bytes(len(raw),*config)
        plan=self.lib.pc_sinc_cached_cache_bytes(*config[:2])
        if cache_size is None:cache_size=(plan if plan<ERROR else 128)+11
        if capacity is None:capacity=(needed if needed<ERROR else 0)+13
        cache=Buffer(bytes((i*37+19)%256 for i in range(cache_size)))
        output=Buffer(capacity,fill=FILL)
        initial=cache.bytes()
        status=self.lib.pc_sinc_cached_resample(source.ptr,source.size,*config,
            cache.ptr,cache.size,output.ptr,output.size)
        if expected is None:expected=needed
        self.assertEqual(status,expected,(len(raw),config,cache_size,capacity))
        value=output.bytes()[:status] if status<ERROR else None
        if status<ERROR:
            self.assertEqual(output.bytes()[status:],bytes([FILL])*(capacity-status))
            used=plan if status and 0<plan<ERROR and cache_size>=plan else 0
            self.assertEqual(cache.bytes()[used:],initial[used:])
            if config[0]==config[1]:self.assertEqual(value,raw)
        else:
            self.assertEqual(output.bytes(),bytes([FILL])*capacity)
            self.assertEqual(cache.bytes(),initial)
        self.assertEqual(source.bytes(),raw)
        if self.oracle and live:
            other=Buffer(capacity,fill=FILL)
            actual=self.oracle.oracle_sinc_cached_resample(source.ptr,source.size,*config,other.ptr,other.size)
            self.assertEqual(actual,status)
            if status<ERROR:self.close(value,other.bytes()[:actual])
            else:self.assertEqual(other.bytes(),bytes([FILL])*capacity)
            type(self).paired+=1;other.assert_canaries()
        if direct and status<ERROR:
            state=Resampler(self.direct,config)
            reference=state.operation("process",raw)[1]+state.operation("flush")[1]
            self.assertEqual(value,reference,config)
            type(self).byte_exact+=1
        for item in (source,cache,output):item.assert_canaries()
        return value,cache.bytes()

    def test_01_original_full_buffer_controls_and_direct_hia_equivalence(self):
        self.assertEqual(len(self.rows),120)
        for row in self.rows:
            raw=b"".join(bytes.fromhex(step.get("input","")) for step in row["steps"])
            expected=b"".join(bytes.fromhex(step["output"]) for step in row["steps"])
            with self.subTest(case=row["label"]):
                value,_=self.run_case(raw,tuple(row["config"]),direct=True)
                self.close(value,expected)

    def test_02_cache_sizes_exact_weights_and_ordered_normalizers(self):
        for config in [(8000,16000),(8000,48000),(44100,48000),(48000,44100),
                       (48000,8000),(64,1),(1,64),(0xffffffff,0xfffffffe),
                       (0xfffffffe,0xffffffff),(8000,8001),(1,1)]:
            input_rate,output_rate=config
            cutoff=min(output_rate/input_rate,1.0)*0.94
            radius=math.ceil(32.0/cutoff)
            period=output_rate//math.gcd(*config)
            total=period*(2*radius+2)*8
            wanted=total if input_rate!=output_rate and total<=EXTENT else 0
            self.assertEqual(self.lib.pc_sinc_cached_cache_bytes(*config),wanted)
            if not wanted:continue
            raw=pcm([32767,-32768,0,1203,-821])
            value,cache=self.run_case(raw,(*config,1))
            if not value:continue
            for phase in sorted({0,period//2,period-1}):
                fraction=(phase*math.gcd(*config))/output_rate
                at=phase*(2*radius+2)*8
                weights=struct.unpack_from("<"+"Q"*(2*radius+2),cache,at)
                total_bits=0
                for n,offset in enumerate(range(-radius,radius+1)):
                    distance=offset-fraction
                    if abs(distance)>=radius:
                        self.assertEqual(weights[n],0x7ff8000000000001)
                    else:
                        expected=self.direct.pc_sinc_weight(bits(cutoff),radius,bits(distance))
                        self.assertEqual(weights[n],expected)
                        total_bits=self.direct.pc_f64_add(total_bits,expected)
                self.assertEqual(weights[-1],total_bits)

    def test_03_native_fallback_small_cache_and_random_multichannel(self):
        rng=random.Random(0xCAC4ED)
        configs=[(8000,16000,1),(16000,8000,2),(44100,48000,3),
                 (48000,44100,1),(8000,8001,2),(0xffffffff,0xfffffffe,1),
                 (64,1,3),(1,64,2)]
        for config in configs:
            raw=pcm([rng.randrange(-32768,32768) for _ in range(39*config[2])])
            baseline,_=self.run_case(raw,config,direct=True)
            plan=self.lib.pc_sinc_cached_cache_bytes(*config[:2])
            for cache_size in sorted({0,1,max(0,plan-1)}):
                result,_=self.run_case(raw,config,cache_size=cache_size)
                self.assertEqual(result,baseline)
        for index in range(24):
            i,o=[(8000,16000),(48000,8000),(44100,48000),(48000,22050),
                 (7999,8000),(7,11)][index%6]
            c=1+index%4
            raw=pcm([rng.randrange(-32768,32768) for _ in range((1+index)*c)])
            self.run_case(raw,(i,o,c),direct=True)

    def test_04_admission_capacity_partial_frame_and_atomic_refusal(self):
        trials=[(b"", (0,0,0),RATE),(b"", (8000,0,0),CHANNELS),
                (b"", (8000,0,1),RATE),(b"", (1,65,1),RATIO),
                (b"", (65,1,1),RATIO),(b"", (8000,16000,65),CHANNELS),
                (b"x", (8000,16000,1),FRAME),(b"xx",(8000,16000,2),FRAME)]
        for raw,config,error in trials:self.run_case(raw,config,expected=error)
        raw=pcm([111,-222]*30)
        for config in [(8000,16000,2),(8000,8001,2),(8000,8000,2)]:
            needed=self.lib.pc_sinc_cached_output_bytes(len(raw),*config)
            for cache_size in (0,4096):
                self.run_case(raw,config,capacity=needed-1,cache_size=cache_size,expected=SMALL)
        for length in (EXTENT+1,(1<<64)-1):
            self.assertEqual(self.lib.pc_sinc_cached_output_bytes(length,8000,16000,1),PROFILE)
        self.assertEqual(self.lib.pc_sinc_cached_output_bytes(EXTENT,1,64,1),PROFILE)
        self.run_case(bytes(16386),(1,64,1),capacity=EXTENT,expected=PROFILE)
        self.run_case(b"", (44100,48000,64),cache_size=4096,capacity=0)
        self.run_case(pcm([311]),(64,1,1),cache_size=4096,capacity=0)

    def test_05_complete_one_mib_input_and_output_profile(self):
        raw=bytes(range(256))*(EXTENT//256)
        result,_=self.run_case(raw,(12345,12345,64),capacity=EXTENT,cache_size=73)
        self.assertEqual(result,raw)
        # Real full output extent, not merely a size-query assertion.
        raw=pcm([12345]*8192)
        result,_=self.run_case(raw,(1,64,1),capacity=EXTENT)
        self.assertEqual(result,pcm([12345]*(EXTENT//2)))

    def test_06_owner_extent_null_wrap_alias_and_unaligned_buffers(self):
        source,cache,out=Buffer(pcm([123,-456]*50)),Buffer(1200,fill=FILL),Buffer(400,fill=FILL)
        args=[source.ptr,source.size,8000,16000,1,cache.ptr,cache.size,out.ptr,out.size]
        trials=[]
        for at in (0,5,7):
            a=list(args);a[at+1]=EXTENT+1;trials.append((1,a))
            a=list(args);a[at]=None;a[at+1]=1;trials.append((2,a))
            a=list(args);a[at]=C.c_void_p((1<<64)-16);a[at+1]=32;trials.append((3,a))
        for a,b in ((0,5),(0,7),(5,7)):
            changed=list(args);changed[b]=changed[a];changed[b+1]=1;trials.append((4,changed))
        before=[buf.bytes() for buf in (source,cache,out)]
        for error,call in trials:
            self.assertEqual(self.lib.pc_sinc_cached_resample(*call),error<<32)
            self.assertEqual([buf.bytes() for buf in (source,cache,out)],before)
        self.assertEqual(self.lib.pc_sinc_cached_resample(None,0,8000,16000,1,None,0,None,0),0)
        raw=pcm([817,-1271]*43)
        expected,_=self.run_case(raw,(8000,16000,1))
        sizes=[len(raw),1152,len(expected)]
        owners=[C.create_string_buffer(bytes([FILL])*(n+2)) for n in sizes]
        C.memmove(C.addressof(owners[0])+1,raw,len(raw))
        ptrs=[C.c_void_p(C.addressof(item)+1) for item in owners]
        self.assertEqual(self.lib.pc_sinc_cached_resample(ptrs[0],sizes[0],8000,16000,1,
            ptrs[1],sizes[1],ptrs[2],sizes[2]),len(expected))
        self.assertEqual(owners[2].raw[1:1+len(expected)],expected)
        for owner,n in zip(owners,sizes):
            self.assertEqual(owner.raw[0],FILL);self.assertEqual(owner.raw[n+1],FILL)
        for buf in (source,cache,out):buf.assert_canaries()

    def test_07_direct_native_source_receipts(self):
        for module in (self.lib,self.direct):
            claims=module.hia_receipt["artifacts"]["shared"]["claims"]
            self.assertTrue(claims["direct_machine_code"])
            for field in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
                self.assertFalse(claims[field])

if __name__=="__main__":
    unittest.main()
