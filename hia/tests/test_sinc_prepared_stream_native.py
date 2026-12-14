"""Native prepared phase banks: explicit immutable-owner contract and streaming parity."""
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
from native import Buffer,load_module
import build_sinc_oracle as original
from generate_sinc_golden import observe_case
from test_sinc_native import Resampler,MAX_TOTAL
from test_sinc_cached_native import controls
from sinc_prepared_baseline import load_baseline
from test_sinc_cached_stream_native import CachedResampler as RebuildResampler, CachedModule as RebuildModule

ERROR=0x80000000
FRAME,SMALL,RATE,CHANNELS,RATIO,PROFILE,STATE,BANK,CONFIG=[ERROR+i for i in range(1,10)]
EXTENT=1<<20
FILL=0xD3
DATA=Path(__file__).with_name("data")/"sinc_original_golden.json"

def pcm(values):
    return struct.pack("<"+"h"*len(values),*values)

def samples(raw):
    return struct.unpack("<"+"h"*(len(raw)//2),raw)

class PreparedModule:
    def __init__(self,native,direct,bank):
        self.native,self.direct,self.bank=native,direct,bank
    def __getattr__(self,name):
        return getattr(self.direct,name)
    def pc_sinc_init(self,state,size,*config):
        check=self.native.pc_sinc_prepared_check_descriptor(self.bank.ptr,self.bank.size,*config)
        if check:return check
        return self.native.pc_sinc_prepared_attach(state,size,self.bank.ptr,self.bank.size)
    def pc_sinc_reset(self,state,size):
        return self.native.pc_sinc_prepared_reset(state,size,self.bank.ptr,self.bank.size)
    def pc_sinc_process(self,*arguments):
        return self.native.pc_sinc_prepared_process(*arguments,self.bank.ptr,self.bank.size)
    def pc_sinc_flush(self,*arguments):
        return self.native.pc_sinc_prepared_flush(*arguments,self.bank.ptr,self.bank.size)

class PreparedResampler(Resampler):
    def __init__(self,native,direct,config,bank=None):
        self.bank_extent=native.pc_sinc_prepared_bank_bytes(*config)
        if self.bank_extent>=ERROR:raise AssertionError("invalid prepared configuration")
        self.bank=bank
        if self.bank is None:
            self.bank=Buffer(bytes((i*37+19)%256 for i in range(self.bank_extent+13)))
            before=self.bank.bytes()
            status=native.pc_sinc_prepared_bank_init(self.bank.ptr,self.bank.size,*config)
            if status:raise AssertionError(("bank init",status))
            assert self.bank.bytes()[self.bank_extent:]==before[self.bank_extent:]
        self.original_bank=self.bank.bytes()
        self.adapter=PreparedModule(native,direct,self.bank)
        super().__init__(self.adapter,config)
    def operation(self,operation,raw=b""):
        before=self.bank.bytes()
        status,output=super().operation(operation,raw)
        assert self.bank.bytes()==before==self.original_bank
        self.bank.assert_canaries()
        return status,output

class SincPreparedStreamNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.native=load_module("audio/sinc_prepared_stream")
        cls.direct=load_module("audio/sinc")
        cls.rebuild=load_module("audio/sinc_cached_stream")
        baseline=os.environ.get("PIPECAT_SINC_PREPARED_BASELINE_BUILD")
        cls.baseline=load_baseline(baseline,os.environ.get("PIPECAT_SINC_PREPARED_BASELINE_SNAPSHOT")) if baseline else None
        fastadd=os.environ.get("PIPECAT_SINC_PREPARED_FASTADD_BASELINE_BUILD")
        cls.fastadd_baseline=load_baseline(fastadd,os.environ.get("PIPECAT_SINC_PREPARED_FASTADD_BASELINE_SNAPSHOT"),
                                         profile="fast_add_v1") if fastadd else None
        pcmfast=os.environ.get("PIPECAT_SINC_PREPARED_PCMFAST_BASELINE_BUILD")
        cls.pcmfast_baseline=load_baseline(pcmfast,os.environ.get("PIPECAT_SINC_PREPARED_PCMFAST_BASELINE_SNAPSHOT"),
                                         profile="pcm16_fast_v1") if pcmfast else None
        cls.previous_prepared_operations=cls.fastadd_prepared_operations=cls.pcmfast_prepared_operations=0
        controls()
        cls.rows=json.loads(DATA.read_text())["cases"]
        path=os.environ.get("PIPECAT_SINC_PREPARED_ORACLE")
        cls.oracle=original.load(path) if path else None
        cls.live_operations=cls.compared=cls.max_error=cls.exact_operations=0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(sinc_prepared_live_original=cls.oracle is not None,
              live_original_operations=cls.live_operations,compared_original_samples=cls.compared,
              max_pcm_lsb_error=cls.max_error,direct_hia_exact_operations=cls.exact_operations,
              previous_prepared_exact_operations=cls.previous_prepared_operations,
              previous_prepared_baseline=cls.baseline is not None,
              fastadd_prepared_exact_operations=cls.fastadd_prepared_operations,
              fastadd_prepared_baseline=cls.fastadd_baseline is not None,
              pcmfast_prepared_exact_operations=cls.pcmfast_prepared_operations,
              pcmfast_prepared_baseline=cls.pcmfast_baseline is not None,
              mandatory_original_cases=len(cls.rows),mandatory_original_steps=sum(len(r["steps"]) for r in cls.rows)),
              sort_keys=True),flush=True)

    def close(self,actual,expected):
        self.assertEqual(len(actual),len(expected))
        maximum=max((abs(a-b) for a,b in zip(samples(actual),samples(expected))),default=0)
        self.assertLessEqual(maximum,1)
        type(self).max_error=max(type(self).max_error,maximum)
        type(self).compared+=len(actual)//2

    def compare_step(self,cached,direct,op,raw=b"",expected=None):
        previous=[]
        for label,library in (("prepared_v1",self.baseline),("fast_add_v1",self.fastadd_baseline),
                              ("pcm16_fast_v1",self.pcmfast_baseline)):
            if library is not None:
                owner=PreparedResampler(library,self.direct,cached.config,bank=cached.bank)
                owner.state=Buffer(cached.state.bytes())
                owner.work=Buffer(cached.work.bytes())
                previous.append((label,owner))
        a=cached.operation(op,raw);b=direct.operation(op,raw)
        for label,owner in previous:
            p=owner.operation(op,raw)
            self.assertEqual(a,p,(cached.config,op,label))
            self.assertEqual(cached.state.bytes(),owner.state.bytes())
            self.assertEqual(cached.work.bytes(),owner.work.bytes())
            self.assertEqual(cached.snapshot(),owner.snapshot())
            if label=="prepared_v1":type(self).previous_prepared_operations+=1
            elif label=="fast_add_v1":type(self).fastadd_prepared_operations+=1
            else:type(self).pcmfast_prepared_operations+=1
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
            cached=PreparedResampler(self.native,self.direct,tuple(row["config"]))
            direct=Resampler(self.direct,tuple(row["config"]))
            self.assertEqual(cached.snapshot().hex(),row["initial"])
            for index,step in enumerate(row["steps"]):
                with self.subTest(case=row["label"],step=index):
                    self.compare_step(cached,direct,step["op"],bytes.fromhex(step.get("input","")),step)

    def test_02_byte_fragmentation_immutable_banks_and_large_period_fallback(self):
        rng=random.Random(0x5CC570EA)
        for config in ((8000,16000,2),(48000,8000,3),(44100,48000,2)):
            raw=pcm([rng.randrange(-32768,32768) for _ in range(117*config[2])])
            baseline=None
            for width in (1,3,127,320):
                prepared=PreparedResampler(self.native,self.direct,config)
                direct=Resampler(self.direct,config)
                result=bytearray()
                for start in range(0,len(raw),width):
                    result.extend(self.compare_step(prepared,direct,"process",raw[start:start+width])[1])
                result.extend(self.compare_step(prepared,direct,"flush")[1])
                if baseline is None:baseline=bytes(result)
                self.assertEqual(bytes(result),baseline)
        for config in ((8000,8001,2),(0xffffffff,0xfffffffe,1),(8000,8000,64)):
            prepared=PreparedResampler(self.native,self.direct,config)
            direct=Resampler(self.direct,config)
            words=struct.unpack("<12Q",prepared.bank.bytes()[:96])
            self.assertEqual(words[9:11],(0,96))
            self.assertEqual(words[11],0 if config[0]==config[1] else 2)
            raw=pcm([rng.randrange(-32768,32768) for _ in range(149*config[2])])
            for start in range(0,len(raw),71):
                self.compare_step(prepared,direct,"process",raw[start:start+71])
            self.compare_step(prepared,direct,"flush")

    def test_03_backpressure_flush_recovery_and_zero_output_calls(self):
        for config in ((8000,16000,2),(48000,8000,3),(8000,8001,1),(8000,8000,2)):
            cached=PreparedResampler(self.native,self.direct,config)
            direct=Resampler(self.direct,config)
            raw=pcm([((n*1871)%65536)-32768 for n in range(250*config[2])])
            source=Buffer(raw)
            required=self.direct.pc_sinc_process_required(cached.state.ptr,cached.state.size,len(raw))
            self.assertGreater(required,0)
            failures=[(required-1,config[2]*8)]
            if config[0]!=config[1]:failures.append((required,config[2]*8-1))
            for output_size,work_size in failures:
                output=Buffer(output_size,fill=FILL);work=Buffer(work_size,fill=FILL)
                before=[b.bytes() for b in (cached.state,source,output,work,cached.bank)]
                status=self.native.pc_sinc_prepared_process(cached.state.ptr,cached.state.size,
                    source.ptr,source.size,output.ptr,output.size,work.ptr,work.size,cached.bank.ptr,cached.bank.size)
                self.assertEqual(status,SMALL)
                self.assertEqual([b.bytes() for b in (cached.state,source,output,work,cached.bank)],before)
                for b in (output,work):b.assert_canaries()
            self.compare_step(cached,direct,"process",raw)
            required=self.direct.pc_sinc_flush_required(cached.state.ptr,cached.state.size)
            if required:
                output,work=Buffer(required-1,fill=FILL),Buffer(config[2]*8,fill=FILL)
                before=[b.bytes() for b in (cached.state,output,work,cached.bank)]
                status=self.native.pc_sinc_prepared_flush(cached.state.ptr,cached.state.size,
                    output.ptr,output.size,work.ptr,work.size,cached.bank.ptr,cached.bank.size)
                self.assertEqual(status,SMALL)
                self.assertEqual([b.bytes() for b in (cached.state,output,work,cached.bank)],before)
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
        owner=PreparedResampler(self.native,self.direct,(8000,16000,1))
        before=owner.bank.bytes()
        self.assertEqual(self.native.pc_sinc_prepared_process(owner.state.ptr,owner.state.size,
            None,0,None,0,None,0,owner.bank.ptr,owner.bank.size),0)
        self.assertEqual(self.native.pc_sinc_prepared_flush(owner.state.ptr,owner.state.size,
            None,0,None,0,owner.bank.ptr,owner.bank.size),0)
        self.assertEqual(owner.bank.bytes(),before)

    def test_04_corrupt_state_and_extent_refusal_is_atomic(self):
        owner=PreparedResampler(self.native,self.direct,(8000,16000,2))
        edits={0:0,8:0,16:1<<32,24:65,32:0x7ff8000000000000,40:0,48:1,
               56:1,64:1,72:MAX_TOTAL+1,80:1,88:1,96:1,104:1,112:4,120:0,128:1,136:1}
        raws=[]
        for at,value in edits.items():
            raw=bytearray(owner.state.bytes());struct.pack_into("<Q",raw,at,value);raws.append(bytes(raw))
        raws.extend((b"",owner.state.bytes()[:143],owner.state.bytes()[:owner.extent-1]))
        for raw in raws:
            state,source,output,work,cache=Buffer(raw),Buffer(b"\0\0"),Buffer(4096,fill=FILL),Buffer(16,fill=FILL),Buffer(1200,fill=FILL)
            before=[b.bytes() for b in (state,source,output,work,cache)]
            self.assertEqual(self.native.pc_sinc_prepared_process(state.ptr,state.size,
                source.ptr,source.size,output.ptr,output.size,work.ptr,work.size,cache.ptr,cache.size),STATE)
            self.assertEqual(self.native.pc_sinc_prepared_flush(state.ptr,state.size,
                output.ptr,output.size,work.ptr,work.size,cache.ptr,cache.size),STATE)
            self.assertEqual([b.bytes() for b in (state,source,output,work,cache)],before)
            for b in (state,source,output,work,cache):b.assert_canaries()
        up=PreparedResampler(self.native,self.direct,(1,64,1))
        source,output=Buffer(EXTENT),Buffer(EXTENT,fill=FILL)
        needed=self.direct.pc_sinc_process_required(up.state.ptr,up.state.size,source.size)
        self.assertGreater(needed,EXTENT);self.assertLess(needed,ERROR)
        before=[b.bytes() for b in (up.state,source,output,up.work,up.bank)]
        self.assertEqual(self.native.pc_sinc_prepared_process(up.state.ptr,up.state.size,
            source.ptr,source.size,output.ptr,output.size,up.work.ptr,up.work.size,up.bank.ptr,up.bank.size),SMALL)
        self.assertEqual([b.bytes() for b in (up.state,source,output,up.work,up.bank)],before)

    def test_05_all_owner_alias_null_wrap_and_extent_guards(self):
        owner=PreparedResampler(self.native,self.direct,(8000,16000,1))
        source,output=Buffer(pcm([111]*100)),Buffer(4096,fill=FILL)
        sets=[
            (self.native.pc_sinc_prepared_process,
             [owner.state.ptr,owner.state.size,source.ptr,source.size,output.ptr,output.size,
              owner.work.ptr,owner.work.size,owner.bank.ptr,owner.bank.size],(0,2,4,6,8)),
            (self.native.pc_sinc_prepared_flush,
             [owner.state.ptr,owner.state.size,output.ptr,output.size,
              owner.work.ptr,owner.work.size,owner.bank.ptr,owner.bank.size],(0,2,4,6))]
        before=[b.bytes() for b in (owner.state,source,output,owner.work,owner.bank)]
        for function,base,positions in sets:
            cases=[]
            for at in positions:
                a=list(base);a[at+1]=EXTENT+1;cases.append((1,a))
                a=list(base);a[at]=None;a[at+1]=1;cases.append((2,a))
                a=list(base);a[at]=C.c_void_p((1<<64)-16);a[at+1]=32;cases.append((3,a))
            for i,left in enumerate(positions):
                for right in positions[i+1:]:
                    if len(base)==10 and left==2 and right==8:continue
                    a=list(base);a[right]=a[left];a[right+1]=1;cases.append((4,a))
            for error,arguments in cases:
                self.assertEqual(function(*arguments),error<<32)
                self.assertEqual([b.bytes() for b in (owner.state,source,output,owner.work,owner.bank)],before)
        for b in (owner.state,source,output,owner.work,owner.bank):b.assert_canaries()

    def test_06_unaligned_state_input_output_work_and_cache(self):
        config=(8000,16000,2)
        raw=pcm([((i*8719)%65536)-32768 for i in range(103*2)])
        expected=PreparedResampler(self.native,self.direct,config)
        first=expected.operation("process",raw)[1]
        tail=expected.operation("flush")[1]
        extent=self.direct.pc_sinc_state_bytes(*config)
        plan=self.native.pc_sinc_prepared_bank_bytes(*config)
        sizes=[extent,len(raw),len(first)+len(tail),16,plan]
        owners=[C.create_string_buffer(bytes([FILL])*(n+2)) for n in sizes]
        pointers=[C.c_void_p(C.addressof(item)+1) for item in owners]
        C.memmove(pointers[1],raw,len(raw))
        self.assertEqual(self.direct.pc_sinc_init(pointers[0],sizes[0],*config),0)
        self.assertEqual(self.native.pc_sinc_prepared_bank_init(pointers[4],sizes[4],*config),0)
        bank_before=owners[4].raw[1:1+sizes[4]]
        status=self.native.pc_sinc_prepared_process(pointers[0],sizes[0],
            pointers[1],sizes[1],pointers[2],sizes[2],pointers[3],sizes[3],pointers[4],sizes[4])
        self.assertEqual(status,len(first));self.assertEqual(owners[2].raw[1:1+status],first)
        tail_pointer=C.c_void_p(pointers[2].value+status)
        self.assertEqual(self.native.pc_sinc_prepared_flush(pointers[0],sizes[0],
            tail_pointer,sizes[2]-status,pointers[3],sizes[3],pointers[4],sizes[4]),len(tail))
        self.assertEqual(owners[2].raw[1:1+sizes[2]],first+tail)
        self.assertEqual(owners[0].raw[1:1+extent],expected.state.bytes()[:extent])
        self.assertEqual(owners[3].raw[1:17],expected.work.bytes()[:16])
        self.assertEqual(owners[4].raw[1:1+sizes[4]],bank_before)
        for owner,size in zip(owners,sizes):
            self.assertEqual(owner.raw[0],FILL);self.assertEqual(owner.raw[size+1],FILL)

    def test_07_large_counters_retirement_and_repeated_streams(self):
        for i,o in ((1,64),(64,1),(0xffffffff,0xfffffffe)):
            cached=PreparedResampler(self.native,self.direct,(i,o,1))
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
            cached=PreparedResampler(self.native,self.direct,config)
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


    def test_09_native_descriptor_and_coefficient_origin(self):
        configurations=((8000,16000,1),(44100,48000,2),(48000,8000,3),
                        (64,1,64),(1,64,1),(8000,8001,1),(8000,8000,2))
        for config in configurations:
            owner=PreparedResampler(self.native,self.direct,config)
            words=struct.unpack("<12Q",owner.bank.bytes()[:96])
            cutoff,radius=struct.unpack_from("<QQ",owner.state.bytes(),32)
            divisor=math.gcd(*config[:2]);phases=config[1]//divisor
            candidate=phases*(2*radius+2)*8
            mode=0 if config[0]==config[1] else 1 if candidate<=EXTENT-96 else 2
            table=candidate if mode==1 else 0
            self.assertEqual(words,(0x314b4e4250534350,1,*config,cutoff,radius,divisor,phases,
                                    table,96+table,mode))
            self.assertEqual(owner.bank_extent,96+table)
            self.assertEqual(self.native.pc_sinc_prepared_check_descriptor(
                owner.bank.ptr,owner.bank.size,*config),0)
            if mode==1:
                rebuilt=RebuildResampler(self.rebuild,self.direct,config)
                frames=max(1,(config[0]+2*config[1]-1)//(2*config[1]))
                raw=pcm([317]*(frames*config[2]))
                self.assertLess(rebuilt.operation("process",raw)[0],ERROR)
                self.assertLess(rebuilt.operation("flush")[0],ERROR)
                self.assertEqual(owner.bank.bytes()[96:96+table],rebuilt.cache.bytes()[:table])
        # This checker intentionally certifies descriptor shape, not numerical
        # provenance. A caller must keep a natively initialized bank immutable.
        owner=PreparedResampler(self.native,self.direct,(8000,16000,1))
        changed=bytearray(owner.bank.bytes());changed[104]^=1
        forged=Buffer(changed)
        self.assertNotEqual(forged.bytes(),owner.bank.bytes())
        self.assertEqual(self.native.pc_sinc_prepared_check_descriptor(
            forged.ptr,forged.size,*owner.config),0)
        # Do not process with this object: it violates the documented owner contract.

    def test_10_initialization_capacity_configuration_and_atomicity(self):
        bad=[((0,0,0),RATE),((8000,0,0),CHANNELS),((8000,0,1),RATE),
             ((1,65,1),RATIO),((65,1,1),RATIO),((8000,16000,65),CHANNELS)]
        for config,status in bad:
            state,bank=Buffer(4096,fill=FILL),Buffer(4096,fill=FILL)
            before=(state.bytes(),bank.bytes())
            self.assertEqual(self.native.pc_sinc_prepared_bank_bytes(*config),status)
            self.assertEqual(self.native.pc_sinc_prepared_bank_init(bank.ptr,bank.size,*config),status)
            self.assertEqual(self.native.pc_sinc_prepared_init(
                state.ptr,state.size,bank.ptr,bank.size,*config),status)
            self.assertEqual((state.bytes(),bank.bytes()),before)
        config=(8000,16000,2)
        sn=self.direct.pc_sinc_state_bytes(*config)
        bn=self.native.pc_sinc_prepared_bank_bytes(*config)
        for state_size,bank_size in ((sn-1,bn),(sn,bn-1),(0,0)):
            state,bank=Buffer(state_size,fill=FILL),Buffer(bank_size,fill=FILL)
            before=(state.bytes(),bank.bytes())
            self.assertEqual(self.native.pc_sinc_prepared_init(
                state.ptr,state.size,bank.ptr,bank.size,*config),SMALL)
            self.assertEqual((state.bytes(),bank.bytes()),before)
            state.assert_canaries();bank.assert_canaries()
        bank=Buffer(bn-1,fill=FILL)
        before=bank.bytes()
        self.assertEqual(self.native.pc_sinc_prepared_bank_init(bank.ptr,bank.size,*config),SMALL)
        self.assertEqual(bank.bytes(),before)
        state,bank=Buffer(sn+13,fill=FILL),Buffer(bn+13,fill=FILL)
        expected_state,expected_bank=Buffer(sn+13,fill=FILL),Buffer(bn+13,fill=FILL)
        self.assertEqual(self.direct.pc_sinc_init(expected_state.ptr,expected_state.size,*config),0)
        self.assertEqual(self.native.pc_sinc_prepared_bank_init(
            expected_bank.ptr,expected_bank.size,*config),0)
        self.assertEqual(self.native.pc_sinc_prepared_init(state.ptr,state.size,bank.ptr,bank.size,*config),0)
        self.assertEqual((state.bytes(),bank.bytes()),(expected_state.bytes(),expected_bank.bytes()))
        short=Buffer(sn-1,fill=FILL);before=short.bytes()
        self.assertEqual(self.native.pc_sinc_prepared_attach(short.ptr,short.size,bank.ptr,bank.size),SMALL)
        self.assertEqual(short.bytes(),before)
        before=(state.bytes(),bank.bytes())
        base=[state.ptr,state.size,bank.ptr,bank.size,*config]
        for at in (0,2):
            for error,pointer,size in ((1,base[at],EXTENT+1),(2,None,1),
                                       (3,C.c_void_p((1<<64)-16),32)):
                args=list(base);args[at]=pointer;args[at+1]=size
                self.assertEqual(self.native.pc_sinc_prepared_init(*args),error<<32)
                self.assertEqual((state.bytes(),bank.bytes()),before)
        self.assertEqual(self.native.pc_sinc_prepared_init(
            state.ptr,state.size,state.ptr,1,*config),4<<32)
        self.assertEqual((state.bytes(),bank.bytes()),before)
        for item in (state,bank,expected_state,expected_bank,short):item.assert_canaries()

    def test_11_malformed_descriptor_and_configuration_mismatch_are_atomic(self):
        owner=PreparedResampler(self.native,self.direct,(8000,16000,2))
        original=owner.bank.bytes()
        corruptions={0:0,8:2,16:0,24:0,32:0,40:1,48:1,56:1,
                     64:1,72:(1<<64)-1,80:96,88:3}
        cases=[]
        for at,value in corruptions.items():
            raw=bytearray(original);struct.pack_into("<Q",raw,at,value)
            cases.append((Buffer(raw),BANK))
        for at,value in ((16,1<<32),(24,1<<32),(32,1<<16)):
            raw=bytearray(original);struct.pack_into("<Q",raw,at,value)
            cases.append((Buffer(raw),BANK))
        cases.extend((Buffer(original[:n]),BANK) for n in (0,95,owner.bank_extent-1))
        for config in ((8000,48000,2),(8000,16000,1),(16000,8000,2)):
            cases.append((PreparedResampler(self.native,self.direct,config).bank,CONFIG))
        source,output,work=Buffer(pcm([19,-23]*101)),Buffer(8192,fill=FILL),Buffer(16,fill=FILL)
        for bank,status in cases:
            before=[item.bytes() for item in (owner.state,source,output,work,bank)]
            self.assertEqual(self.native.pc_sinc_prepared_check_descriptor(
                bank.ptr,bank.size,*owner.config),status)
            self.assertEqual(self.native.pc_sinc_prepared_process(owner.state.ptr,owner.state.size,
                source.ptr,source.size,output.ptr,output.size,work.ptr,work.size,bank.ptr,bank.size),status)
            self.assertEqual(self.native.pc_sinc_prepared_flush(owner.state.ptr,owner.state.size,
                output.ptr,output.size,work.ptr,work.size,bank.ptr,bank.size),status)
            self.assertEqual(self.native.pc_sinc_prepared_reset(
                owner.state.ptr,owner.state.size,bank.ptr,bank.size),status)
            if status==BANK:
                self.assertEqual(self.native.pc_sinc_prepared_attach(
                    owner.state.ptr,owner.state.size,bank.ptr,bank.size),BANK)
            self.assertEqual([item.bytes() for item in (owner.state,source,output,work,bank)],before)
            for item in (owner.state,source,output,work,bank):item.assert_canaries()
        different=PreparedResampler(self.native,self.direct,(16000,8000,2))
        reference=Resampler(self.direct,different.config)
        target=Buffer(reference.extent+13,fill=FILL)
        before=different.bank.bytes()
        self.assertEqual(self.native.pc_sinc_prepared_attach(
            target.ptr,target.size,different.bank.ptr,different.bank.size),0)
        self.assertEqual(target.bytes(),reference.state.bytes())
        self.assertEqual(different.bank.bytes(),before)

    def test_12_shared_bank_independent_streams_and_interchangeable_execution(self):
        rng=random.Random(0x50EB4A11)
        for config in ((8000,16000,2),(44100,48000,2),(48000,8000,3)):
            first=PreparedResampler(self.native,self.direct,config)
            second=PreparedResampler(self.native,self.direct,config,bank=first.bank)
            references=[Resampler(self.direct,config),Resampler(self.direct,config)]
            owners=[first,second]
            self.assertIs(first.bank,second.bank)
            scratch=[Buffer(self.rebuild.pc_sinc_cached_stream_cache_bytes(*config[:2]),fill=FILL)
                     for _ in owners]
            adapters=[[owner.adapter,self.direct,RebuildModule(self.rebuild,self.direct,scratch[index])]
                      for index,owner in enumerate(owners)]
            before=first.bank.bytes()
            for call in range(18):
                for index,owner in enumerate(owners):
                    owner.module=adapters[index][(call+index)%3]
                    raw=bytes(rng.randrange(256) for _ in range(1+((call*127+index*31)%181)))
                    self.compare_step(owner,references[index],"process",raw)
                if call==7:
                    first.module=first.adapter
                    self.compare_step(first,references[0],"reset")
            for index,owner in enumerate(owners):
                owner.module=owner.adapter
                pending=struct.unpack_from("<Q",owner.state.bytes(),112)[0]
                if pending:
                    missing=2*config[2]-pending
                    self.compare_step(owner,references[index],"process",bytes(missing))
                self.compare_step(owner,references[index],"flush")
                self.compare_step(owner,references[index],"process",pcm([71]*config[2]*113))
                self.compare_step(owner,references[index],"flush")
            self.assertEqual(first.bank.bytes(),before)
            for item in scratch:item.assert_canaries()

    def test_13_readonly_input_can_overlap_immutable_bank(self):
        owner=PreparedResampler(self.native,self.direct,(8000,16000,1))
        direct=Resampler(self.direct,owner.config)
        before=owner.bank.bytes()
        raw=before[:2]
        status=self.native.pc_sinc_prepared_process(owner.state.ptr,owner.state.size,
            owner.bank.ptr,2,None,0,None,0,owner.bank.ptr,owner.bank.size)
        self.assertEqual(status,0)
        self.assertEqual(direct.operation("process",raw),(0,b""))
        self.assertEqual(owner.state.bytes(),direct.state.bytes())
        self.compare_step(owner,direct,"flush")
        self.assertEqual(owner.bank.bytes(),before)

    def test_14_owner_guards_for_preparation_attachment_and_reset(self):
        owner=PreparedResampler(self.native,self.direct,(8000,16000,1))
        sets=[
            (self.native.pc_sinc_prepared_bank_init,
             [owner.bank.ptr,owner.bank.size,*owner.config],(0,)),
            (self.native.pc_sinc_prepared_check_descriptor,
             [owner.bank.ptr,owner.bank.size,*owner.config],(0,)),
            (self.native.pc_sinc_prepared_attach,
             [owner.state.ptr,owner.state.size,owner.bank.ptr,owner.bank.size],(0,2)),
            (self.native.pc_sinc_prepared_reset,
             [owner.state.ptr,owner.state.size,owner.bank.ptr,owner.bank.size],(0,2))]
        before=(owner.state.bytes(),owner.work.bytes(),owner.bank.bytes())
        for function,base,positions in sets:
            for at in positions:
                for error,pointer,size in ((1,base[at],EXTENT+1),(2,None,1),
                                           (3,C.c_void_p((1<<64)-16),32)):
                    arguments=list(base);arguments[at]=pointer;arguments[at+1]=size
                    self.assertEqual(function(*arguments),error<<32)
                    self.assertEqual((owner.state.bytes(),owner.work.bytes(),owner.bank.bytes()),before)
            if len(positions)==2:
                arguments=list(base);arguments[2]=arguments[0];arguments[3]=1
                self.assertEqual(function(*arguments),4<<32)
                self.assertEqual((owner.state.bytes(),owner.work.bytes(),owner.bank.bytes()),before)
        for item in (owner.state,owner.work,owner.bank):item.assert_canaries()

if __name__=="__main__":
    unittest.main()
