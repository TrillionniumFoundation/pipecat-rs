"""Execute native HIA onset against complete original Rust and retained observations."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import struct
import unittest
from native import Buffer,load_module
from build_onset_oracle import load as load_oracle,source_hashes,digest,ADAPTER
from onset_cases import detection_cases,normalization_cases,configuration_rates,LEGACY,bits,pcm
from generate_onset_original import observe

HERE=Path(__file__).resolve().parent
CHANNELS,CONFIG,CAPACITY,PROFILE=0x80000001,0x80000002,0x80000003,0x80000004
MAX=1048576
GATE=0x3f847ae147ae147b

class OnsetNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("audio/onset")
        cls.fixture=json.loads((HERE/"data/onset_original.json").read_text())
        fixture=cls.fixture
        if (fixture.get("schema")!="pipecat.hia.onset-original.v1"
            or fixture["original_sources"]!=source_hashes()
            or fixture["adapter_sha256"]!=digest(ADAPTER)
            or fixture["builder_sha256"]!=digest(HERE/"build_onset_oracle.py")
            or fixture["recipes_sha256"]!=digest(HERE/"onset_cases.py")
            or fixture["legacy_sha256"]!=digest(LEGACY)
            or fixture["default_gate_bits"]!=GATE):
            raise AssertionError("retained onset observations do not bind the current original sources")
        cls.oracle=load_oracle(os.environ["PIPECAT_ONSET_ORACLE"]) if os.environ.get("PIPECAT_ONSET_ORACLE") else None
        cls.native_cases=cls.live_cases=0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(onset_native_calls=cls.native_cases,live_original_calls=cls.live_cases,
            retained_detection_cases=len(cls.fixture["cases"]),
            retained_mono_samples=sum(x["samples"] for x in cls.fixture["normalization"]),
            retained_configuration_rates=cls.fixture["configuration"]["count"])))

    def invoke(self,raw,rate=16000,channels=1,prepared=None,*,scratch_size=None,out_size=25,shift=0):
        count=len(raw)//(channels*2) if channels else 0
        size=min(MAX,count*8+17) if scratch_size is None else scratch_size
        source=Buffer(b"!"*shift+raw+b"?"*3)
        scratch=Buffer(size,fill=0xA5);output=Buffer(out_size,fill=0xCC)
        args=[C.c_void_p(source.ptr.value+shift),len(raw),rate,channels]
        if prepared is None:
            result=self.lib.pc_onset_default(*args,scratch.ptr,scratch.size,output.ptr,output.size)
        else:
            result=self.lib.pc_onset_prepared(*args,*prepared,scratch.ptr,scratch.size,output.ptr,output.size)
        self.assertEqual(source.bytes(),b"!"*shift+raw+b"?"*3)
        for buffer in (source,scratch,output):buffer.assert_canaries()
        value=None
        if result==0:
            self.assertGreaterEqual(out_size,16)
            present,reserved,index=struct.unpack("<IIQ",output.bytes()[:16])
            self.assertIn(present,(0,1));self.assertEqual(reserved,0)
            if present:value=index
            else:self.assertEqual(index,0)
            self.assertEqual(output.bytes()[16:],b"\xCC"*(out_size-16))
            used=min(count*8,size)
            self.assertEqual(scratch.bytes()[used:],b"\xA5"*(size-used))
        else:
            self.assertEqual(output.bytes(),b"\xCC"*out_size)
            self.assertEqual(scratch.bytes(),b"\xA5"*size)
        type(self).native_cases+=1
        return dict(status=result,index=value),scratch,output

    def test_retained_complete_original_and_prepared_loop_observations(self):
        rows=list(detection_cases())
        self.assertEqual(len(rows),len(self.fixture["cases"]))
        self.assertEqual(self.fixture["full_original_default_cases"],65)
        self.assertEqual(self.fixture["full_original_config_cases"],96)
        self.assertEqual(self.fixture["source_extracted_prepared_cases"],39)
        for row,saved in zip(rows,self.fixture["cases"]):
            with self.subTest(case=row["id"]):
                self.assertEqual(row["id"],saved["id"])
                self.assertEqual(hashlib.sha256(row["raw"]).hexdigest(),saved["input_sha256"])
                prepared=None if row["mode"]=="default" else (
                    row["frame"],row["hop"],row["minimum"],saved["gate_bits"])
                actual,_,_=self.invoke(row["raw"],row["rate"],row["channels"],prepared)
                self.assertEqual(actual,saved["expected"])
                if "legacy_expected" in row:
                    self.assertEqual(actual,dict(status=0,index=row["legacy_expected"]))
                if self.oracle:
                    self.assertEqual(actual,observe(self.oracle,row))
                    type(self).live_cases+=1

    def test_default_configuration_matches_original_round_ties_even_and_powf(self):
        inputs,outputs=hashlib.sha256(),hashlib.sha256()
        rates=configuration_rates()
        self.assertEqual(len(rates),self.fixture["configuration"]["count"])
        for rate in rates:
            out=Buffer(41,fill=0xCC)
            self.assertEqual(self.lib.pc_onset_default_config(rate,out.ptr,out.size),0)
            self.assertEqual(out.bytes()[32:],b"\xCC"*9);out.assert_canaries()
            frame,hop,minimum,gate=struct.unpack("<4Q",out.bytes()[:32])
            self.assertEqual(minimum,50);self.assertEqual(gate,GATE)
            inputs.update(struct.pack("<I",rate));outputs.update(out.bytes()[:32])
            if self.oracle:
                other=Buffer(32)
                self.assertEqual(self.oracle.oracle_onset_default_config(rate,other.ptr,other.size),0)
                self.assertEqual(other.bytes(),out.bytes()[:32])
                type(self).live_cases+=1
        self.assertEqual(inputs.hexdigest(),self.fixture["configuration"]["input_sha256"])
        self.assertEqual(outputs.hexdigest(),self.fixture["configuration"]["output_sha256"])
        for rate,frame,hop in ((50,1,1),(150,2,1),(250,2,1),(500,5,1),(1500,15,2),(2500,25,2)):
            out=Buffer(32)
            self.assertEqual(self.lib.pc_onset_default_config(rate,out.ptr,out.size),0)
            self.assertEqual(struct.unpack("<4Q",out.bytes()),(frame,hop,50,GATE))

    def test_f32_downmix_normalization_is_bit_exact_to_original(self):
        rows=list(normalization_cases())
        self.assertEqual(len(rows),len(self.fixture["normalization"]))
        for (name,channels,raw),saved in zip(rows,self.fixture["normalization"]):
            with self.subTest(case=name):
                self.assertEqual(name,saved["id"])
                self.assertEqual(hashlib.sha256(raw).hexdigest(),saved["input_sha256"])
                result,scratch,_=self.invoke(raw,16000,channels,(1,1,1,bits(float("inf"))))
                self.assertEqual(result,dict(status=0,index=None))
                used=saved["samples"]*8
                self.assertEqual(hashlib.sha256(scratch.bytes()[:used]).hexdigest(),saved["mono_sha256"])
                if self.oracle:
                    out=Buffer(used)
                    self.assertEqual(self.oracle.oracle_onset_mono(raw,len(raw),16000,channels,out.ptr,out.size),used)
                    self.assertEqual(out.bytes(),scratch.bytes()[:used])
                    out.assert_canaries();type(self).live_cases+=1

    def test_strict_gate_and_float32_rounding_change_observable_decision(self):
        raw=pcm([8192,-8192]*8)
        for gate,expected in ((bits(0.25)-1,1),(bits(0.25),None),(bits(0.25)+1,None)):
            got,_,_=self.invoke(raw,prepared=(2,1,1,gate))
            self.assertEqual(got,dict(status=0,index=expected))
        raw=pcm([x for _ in range(8) for x in (327,328,328,-327,-328,-328)])
        f32=struct.unpack("<f",struct.pack("<f",983/3))[0]/32768.0
        self.assertNotEqual(f32,(983/3)/32768.0)
        for gate,expected in ((bits(f32)-1,1),(bits(f32),None),(bits(f32)+1,None)):
            got,_,_=self.invoke(raw,channels=3,prepared=(2,1,1,gate))
            self.assertEqual(got,dict(status=0,index=expected))

    def test_zero_rate_precedes_channels_and_prepared_configuration(self):
        for channels in (0,1,32768,65535,0xffffffff):
            got,scratch,_=self.invoke(b"\xff"*31,0,channels,scratch_size=0)
            self.assertEqual(got,dict(status=0,index=None))
            got,_,_=self.invoke(b"\xff"*31,0,channels,(0,0,0,bits(float("nan"))),scratch_size=0)
            self.assertEqual(got,dict(status=0,index=None))
            self.assertEqual(scratch.size,0)

    def test_channels_configuration_and_none_admission(self):
        for channels in (0,32768,65535,0xffffffff):
            got,_,_=self.invoke(b"",1,channels,scratch_size=0)
            self.assertEqual(got["status"],CHANNELS)
        for frame,hop,minimum,gate in ((0,1,1,GATE),(1,0,1,GATE),(1,1,0,GATE),
                                       (1,1,1,bits(-0.001)),(1,1,1,bits(float("nan"))),
                                       (1,1,1,bits(float("-inf")))):
            got,_,_=self.invoke(b"",1,1,(frame,hop,minimum,gate),scratch_size=0)
            self.assertEqual(got["status"],CONFIG)
        for prepared in ((1000,1,1,GATE),(2,1,1000,GATE),(1,1,1,bits(float("inf")))):
            got,_,_=self.invoke(b"\0"*8,1,1,prepared,
                                scratch_size=0 if prepared[0]>4 or prepared[2]>5 else None)
            self.assertEqual(got,dict(status=0,index=None))
        # A valid but enormous frame is None before bounded work admission.
        got,_,_=self.invoke(b"\0"*MAX,0xffffffff,1,scratch_size=0)
        self.assertEqual(got,dict(status=0,index=None))

    def test_dc_and_signed_channel_cancellation_remove_energy(self):
        for value in (-32768,-32767,-1,0,1,12345,32767):
            got,_,_=self.invoke(pcm([value]*160),prepared=(31,7,1,0))
            self.assertEqual(got,dict(status=0,index=None))
        raw=pcm([x for _ in range(160) for x in (16000,-16000)])
        got,_,_=self.invoke(raw,channels=2,prepared=(8,2,1,0))
        self.assertEqual(got,dict(status=0,index=None))

    def test_trailing_partial_channel_frames_are_ignored(self):
        raw=pcm([1000,2000,-1000,-2000]*16)
        base,_,_=self.invoke(raw,channels=2,prepared=(3,2,2,GATE))
        for suffix in (b"\xff",b"\xff\xff",b"\xff\xff\xff"):
            got,_,_=self.invoke(raw+suffix,channels=2,prepared=(3,2,2,GATE))
            self.assertEqual(got,base)
        for size in range(6):
            got,_,_=self.invoke(b"\xff"*size,channels=3,prepared=(1,1,1,0),scratch_size=0)
            self.assertEqual(got,dict(status=0,index=None))

    def test_short_output_and_scratch_capacity_are_atomic(self):
        raw=pcm([8192,-8192]*16);need=32*8
        for size in range(16):
            got,_,_=self.invoke(raw,prepared=(4,1,1,GATE),scratch_size=need,out_size=size)
            self.assertEqual(got["status"],CAPACITY)
        for size in (0,1,need-1):
            got,_,_=self.invoke(raw,prepared=(4,1,1,GATE),scratch_size=size,out_size=16)
            self.assertEqual(got["status"],CAPACITY)
        got,_,_=self.invoke(raw,prepared=(4,1,1,GATE),scratch_size=need,out_size=16)
        self.assertEqual(got["status"],0);self.assertIsNotNone(got["index"])
        for size in range(32):
            out=Buffer(size,fill=0xCC)
            self.assertEqual(self.lib.pc_onset_default_config(16000,out.ptr,out.size),CAPACITY)
            self.assertEqual(out.bytes(),b"\xCC"*size);out.assert_canaries()

    def test_work_profile_exact_limit_and_rejection(self):
        # Even frame gives n+1 starts at hop=1.
        raw=b"\0"*(4095*2)
        got,_,_=self.invoke(raw,prepared=(512,1,1,GATE))
        self.assertEqual(got,dict(status=0,index=None))
        got,_,_=self.invoke(raw+b"\0\0",prepared=(512,1,1,GATE))
        self.assertEqual(got["status"],PROFILE)
        got,_,_=self.invoke(b"\0"*262144,prepared=(1,1,1,0),scratch_size=MAX)
        self.assertEqual(got,dict(status=0,index=None))
        got,_,_=self.invoke(b"\0"*262146,prepared=(1,1,1,0),scratch_size=MAX)
        self.assertEqual(got["status"],PROFILE)

    def test_scratch_size_query_tracks_full_frames_and_profile(self):
        for channels in (1,2,3,7,32767):
            for count in (0,1,2,17):
                length=count*channels*2
                if length<=MAX:
                    self.assertEqual(self.lib.pc_onset_scratch_bytes(length,channels),count*8)
                    if length+channels*2-1<=MAX:
                        self.assertEqual(self.lib.pc_onset_scratch_bytes(length+channels*2-1,channels),count*8)
        self.assertEqual(self.lib.pc_onset_scratch_bytes(262144,1),MAX)
        self.assertEqual(self.lib.pc_onset_scratch_bytes(262146,1),PROFILE)
        self.assertEqual(self.lib.pc_onset_scratch_bytes(MAX+1,1),PROFILE)
        for channels in (0,32768,65535,0xffffffff):
            self.assertEqual(self.lib.pc_onset_scratch_bytes(0,channels),CHANNELS)

    def test_unaligned_and_null_empty_foreign_buffers(self):
        raw=pcm([8192,-8192]*16)
        expected,_,_=self.invoke(raw,prepared=(4,1,1,GATE))
        for shift in range(1,8):
            got,_,_=self.invoke(raw,prepared=(4,1,1,GATE),shift=shift)
            self.assertEqual(got,expected)
        out=Buffer(18,fill=0xCC);scratch=Buffer(258,fill=0xA5);source=Buffer(b"!"+raw+b"?")
        result=self.lib.pc_onset_prepared(C.c_void_p(source.ptr.value+1),len(raw),16000,1,4,1,1,GATE,
            C.c_void_p(scratch.ptr.value+1),256,C.c_void_p(out.ptr.value+1),16)
        self.assertEqual(result,0)
        self.assertEqual(out.bytes()[:1]+out.bytes()[-1:],b"\xCC"*2)
        self.assertEqual(scratch.bytes()[:1]+scratch.bytes()[-1:],b"\xA5"*2)
        for buffer in (source,scratch,out):buffer.assert_canaries()
        out=Buffer(16,fill=0xCC)
        self.assertEqual(self.lib.pc_onset_default(None,0,16000,1,None,0,out.ptr,out.size),0)
        self.assertEqual(out.bytes(),b"\0"*16)

    def test_borrowed_abi_extent_null_wrap_and_alias_rejections(self):
        source,scratch,out=Buffer(pcm([8192,-8192]*16)),Buffer(256,fill=0xA5),Buffer(32,fill=0xCC)
        args=[source.ptr,source.size,16000,1,scratch.ptr,scratch.size,out.ptr,out.size]
        saved=[x.bytes() for x in (source,scratch,out)]
        cases=[({1:MAX+1},1),({5:MAX+1},1),({7:MAX+1},1),
               ({0:None},2),({4:None},2),({6:None},2),
               ({0:C.c_void_p((1<<64)-4),1:8},3),
               ({4:source.ptr,5:source.size},4),({6:source.ptr},4),({6:scratch.ptr},4)]
        for changes,code in cases:
            call=args[:]
            for at,value in changes.items():call[at]=value
            self.assertEqual(self.lib.pc_onset_default(*call),code<<32)
            self.assertEqual([x.bytes() for x in (source,scratch,out)],saved)
        # ABI checks still precede Core's zero-rate shortcut.
        self.assertEqual(self.lib.pc_onset_default(None,1,0,0,scratch.ptr,scratch.size,out.ptr,out.size),2<<32)
        for buffer in (source,scratch,out):buffer.assert_canaries()

if __name__=="__main__":unittest.main(verbosity=2)
