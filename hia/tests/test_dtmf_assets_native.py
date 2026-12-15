"""Fixed original WAV pack: native integrity, selection, parsing and resampling."""
from __future__ import annotations
import array
import base64
import ctypes as C
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import random
import struct
import sys
import unittest
import zlib
from native import Buffer,HIA_ROOT,load_module
import build_dtmf_assets_oracle as original
import dtmf_assets_auto_fixture as auto_fixture

KEY,SMALL,RATE,PACK,RATIO,FORMAT=0x80000001,0x80000002,0x80000003,0x80000004,0x80000005,0x80000006
EXTENT,MASK=1<<20,(1<<64)-1
PACK_PATH=HIA_ROOT/"audio/assets/dtmf.pack"
MANIFEST=HIA_ROOT/"audio/dtmf_assets.manifest.json"
FIXTURE=Path(__file__).with_name("data")/"dtmf_assets_original.json"
_spec=importlib.util.spec_from_file_location("dtmf_assets_pack_author",HIA_ROOT/"audio/generate_dtmf_assets.py")
bundle=importlib.util.module_from_spec(_spec);_spec.loader.exec_module(bundle)

def digest(value):
    return hashlib.sha256(value).hexdigest()

def samples(value):
    result=array.array("h");result.frombytes(value)
    if sys.byteorder!="little":result.byteswap()
    return result

def retained_specs():
    result=[dict(key=key,rate=rate) for rate in (8000,16000) for key in range(12)]
    result.extend(dict(key=i%12,rate=rate) for i,rate in enumerate(
        (125,126,1000,4000,8001,11025,22050,44100,48000,512000)))
    return result

def retained_pcm(case):
    raw=zlib.decompress(base64.b64decode(case["pcm_zlib_base64"],validate=True))
    if digest(raw)!=case["pcm_sha256"] or len(raw)!=case["pcm_bytes"]:
        raise AssertionError("retained original PCM digest/length mismatch")
    return raw

class DtmfAssetsNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("audio/dtmf_assets")
        cls.raw=PACK_PATH.read_bytes();cls.manifest=json.loads(MANIFEST.read_text())
        data,manifest=bundle.materialize()
        if data!=cls.raw or manifest!=MANIFEST.read_text():
            raise AssertionError("resource pack does not exactly match all original WAV files")
        cls.pack=Buffer(cls.raw)
        path=os.environ.get("PIPECAT_DTMF_ASSETS_ORACLE")
        cls.oracle=original.load(path) if path else None
        cls.calls=cls.compared=cls.max_error=0
        cls.fixture=json.loads(FIXTURE.read_text())
        cls.direct_controls=auto_fixture.load(retained_specs())
        f=cls.fixture
        if (f.get("schema")!="pipecat.hia.dtmf-assets-original.v1"
            or f["original_sources"]!=original.source_hashes()
            or f["adapter_sha256"]!=original.digest(original.ADAPTER)
            or f["builder_sha256"]!=original.digest(original.__file__)
            or f["pack_sha256"]!=digest(cls.raw)
            or [r["input"] for r in f["cases"]]!=retained_specs()):
            raise AssertionError("retained resource controls do not bind current original code/assets")
        if (f["oracle_receipt"]["rust_release"]!=original.RELEASE
            or f["oracle_receipt"]["production_dependency"] is not False
            or f["oracle_receipt"]["original_sources"]!=f["original_sources"]):
            raise AssertionError("invalid original static-resource oracle provenance")

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(dtmf_assets_live_original=cls.oracle is not None,
              paired_original_calls=cls.calls,compared_samples=cls.compared,
              max_pcm_lsb_error=cls.max_error,retained_original_cases=len(cls.fixture["cases"])),
              sort_keys=True),flush=True)

    def compare(self,got,expected,exact=False):
        self.assertEqual(len(got),len(expected))
        a,b=samples(got),samples(expected)
        maximum=max((abs(x-y) for x,y in zip(a,b)),default=0)
        self.assertLessEqual(maximum,0 if exact else 1)
        type(self).max_error=max(type(self).max_error,maximum)
        type(self).compared+=len(a)

    def verify(self,raw,expected,capacity=112):
        pack=Buffer(raw);work=Buffer(bytes((i*73+11)%256 for i in range(capacity)))
        before=work.bytes()
        status=self.lib.pc_dtmf_asset_verify(pack.ptr,pack.size,work.ptr,work.size)
        self.assertEqual(status,expected)
        self.assertEqual(work.bytes(),before);self.assertEqual(pack.bytes(),raw)
        pack.assert_canaries();work.assert_canaries()

    def info(self,key,rate,expected=0,raw=None,capacity=80,work_capacity=112):
        pack=self.pack if raw is None else Buffer(raw)
        out=Buffer(capacity,fill=0xCC);work=Buffer(bytes((i*47+19)%256 for i in range(work_capacity)))
        before=work.bytes()
        result=self.lib.pc_dtmf_asset_info(pack.ptr,pack.size,key,rate,out.ptr,out.size,work.ptr,work.size)
        self.assertEqual(result,expected)
        if result==0:
            words=struct.unpack("<8Q",out.bytes()[:64])
            self.assertEqual(words,(key*8078,8078,key*8078+78,8000,8000,1,
                                    2*((rate+1)//2),self.lib.pc_dtmf_asset_state_bytes(rate)))
            self.assertEqual(out.bytes()[64:],b"\xCC"*(capacity-64))
        else:self.assertEqual(out.bytes(),b"\xCC"*capacity)
        self.assertEqual(work.bytes(),before)
        for item in (pack,out,work):item.assert_canaries()

    def load_asset(self,key,rate,expected=None,raw=None,state_capacity=None,capacity=None,work_capacity=112,live=True,witness=None):
        pack=self.pack if raw is None else Buffer(raw)
        needed=self.lib.pc_dtmf_asset_output_bytes(rate)
        state_needed=self.lib.pc_dtmf_asset_state_bytes(rate)
        if state_capacity is None:state_capacity=(state_needed if state_needed<KEY else 292)+13
        if capacity is None:capacity=(needed if needed<KEY else 8000)+17
        state=Buffer(state_capacity,fill=0x55)
        output=Buffer(capacity,fill=0xCC)
        work=Buffer(bytes((i*29+7)%256 for i in range(work_capacity)));before=work.bytes()
        status=self.lib.pc_dtmf_asset_load(pack.ptr,pack.size,key,rate,
            state.ptr,state.size,output.ptr,output.size,work.ptr,work.size)
        if expected is None:expected=needed
        self.assertEqual(status,expected,(key,rate))
        if status<KEY:
            value=output.bytes()[:status]
            self.assertEqual(output.bytes()[status:],b"\xCC"*(capacity-status))
            self.assertEqual(state.bytes()[state_needed:],b"\x55"*(state_capacity-state_needed))
            self.assertEqual(work.bytes()[8:],before[8:])
            if rate==8000:self.assertEqual(work.bytes(),before)
            for offset in (56,64,72,80,88,96,104,112):
                self.assertEqual(struct.unpack_from("<Q",state.bytes(),offset)[0],0)
        else:
            value=None
            self.assertEqual(state.bytes(),b"\x55"*state_capacity)
            self.assertEqual(output.bytes(),b"\xCC"*capacity)
            self.assertEqual(work.bytes(),before)
        if (self.oracle and live and raw is None and expected not in (PACK,FORMAT)
            and (state_capacity>=state_needed and work_capacity>=96 or expected!=SMALL)):
            other=Buffer(capacity,fill=0xCC)
            reference=self.oracle.oracle_dtmf_asset_load(key,rate,other.ptr,other.size)
            # State/work capacity limits belong to the borrowed HIA owner profile.
            if state_capacity>=state_needed and work_capacity>=96 or expected not in (SMALL,):
                self.assertEqual(reference,status)
                if status<KEY:self.compare(value,other.bytes()[:reference],exact=rate==8000)
                else:self.assertEqual(other.bytes(),b"\xCC"*capacity)
            type(self).calls+=1;other.assert_canaries()
        for item in (pack,state,output,work):item.assert_canaries()
        if witness is not None:
            auto_fixture.compare(witness,state.bytes(),output.bytes(),work.bytes(),status)
        return value

    def test_01_retained_and_live_original_resources(self):
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for field in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[field])
        self.assertEqual(len(self.fixture["cases"]),34)
        for case,witness in zip(self.fixture["cases"],self.direct_controls,strict=True):
            spec=case["input"];reference=retained_pcm(case)
            print(json.dumps(dict(asset_case=spec,bytes=len(reference))),flush=True)
            value=self.load_asset(spec["key"],spec["rate"],witness=witness)
            self.compare(value,reference,exact=spec["rate"]==8000)

    def test_02_native_pack_identity_selection_and_metadata(self):
        self.assertEqual(self.lib.pc_dtmf_asset_pack_bytes(),96936)
        self.assertEqual(self.lib.pc_dtmf_asset_work_bytes(),96)
        self.assertEqual(self.lib.pc_dtmf_asset_wav_bytes(),8078)
        self.verify(self.raw,0)
        for key,row in enumerate(self.manifest["assets"]):
            self.assertEqual(row["key"],key)
            self.assertEqual(row["offset"],key*8078)
            wav=(HIA_ROOT.parent/row["original_path"]).read_bytes()
            self.assertEqual(digest(wav),row["sha256"])
            self.assertEqual(self.raw[key*8078:(key+1)*8078],wav)
            out=Buffer(8097,fill=0xCC);work=Buffer(bytes(range(112)));before=work.bytes()
            status=self.lib.pc_dtmf_asset_wav(self.pack.ptr,self.pack.size,key,
                out.ptr,out.size,work.ptr,work.size)
            self.assertEqual(status,8078);self.assertEqual(out.bytes()[:8078],wav)
            self.assertEqual(out.bytes()[8078:],b"\xCC"*19);self.assertEqual(work.bytes(),before)
            for item in (out,work):item.assert_canaries()
            self.info(key,8000);self.info(key,11025)
            self.assertEqual(self.load_asset(key,8000),wav[78:])
        self.assertEqual(self.pack.bytes(),self.raw)

    def test_03_full_pack_hash_detects_unselected_resource_changes(self):
        rng=random.Random(0x5041434b)
        positions=[0,8077,8078,96935]
        positions.extend(rng.randrange(len(self.raw)) for _ in range(80))
        for at in positions:
            raw=bytearray(self.raw);raw[at]^=1
            self.verify(bytes(raw),PACK)
        for key in range(12):
            raw=bytearray(self.raw);raw[(key+1)*8078-1]^=0x80
            self.info(key,8000,PACK,raw=bytes(raw))
            self.load_asset(key,8000,PACK,raw=bytes(raw))
        wrong=self.raw[8078:16156]+self.raw[8078:]
        self.info(0,8000,PACK,raw=wrong)
        for raw in (b"",self.raw[:1],self.raw[:8078],self.raw[:-1],self.raw+b"x"):
            self.verify(raw,PACK);self.info(0,8000,PACK,raw=raw)
        self.verify(self.raw,SMALL,capacity=95)
        self.verify(self.raw,0,capacity=96)

    def test_04_selected_wav_parser_is_native_and_bounded(self):
        mutations=[(0,b"RIFX"),(4,struct.pack("<I",0xffffffff)),(8,b"XXXX"),
                   (12,b"JUNK"),(16,struct.pack("<I",15)),(20,struct.pack("<H",3)),
                   (22,struct.pack("<H",0)),(24,struct.pack("<I",0)),
                   (24,struct.pack("<I",16000)),(28,struct.pack("<I",1)),
                   (32,struct.pack("<H",1)),(34,struct.pack("<H",8)),
                   (36,b"data"),(40,struct.pack("<I",0xffffffff)),
                   (70,b"JUNK"),(74,struct.pack("<I",8001))]
        for key in range(12):
            for at,data in mutations:
                raw=bytearray(self.raw);start=key*8078+at;raw[start:start+len(data)]=data
                self.info(key,8000,FORMAT,raw=bytes(raw))
        # A structurally valid LIST payload mutation is caught by native SHA.
        raw=bytearray(self.raw);raw[50]^=1
        self.info(0,8000,PACK,raw=bytes(raw))

    def test_05_rate_rounding_limits_and_refusal_atomicity(self):
        for rate,error in ((0,RATE),(1,RATIO),(124,RATIO),(512001,RATIO),(0xffffffff,RATIO)):
            self.assertEqual(self.lib.pc_dtmf_asset_state_bytes(rate),error)
            self.assertEqual(self.lib.pc_dtmf_asset_output_bytes(rate),error)
            self.info(0,rate,error)
            self.load_asset(0,rate,error)
        for rate in (125,126,127,7999,8000,8001,11025,512000):
            self.assertEqual(self.lib.pc_dtmf_asset_output_bytes(rate),2*((rate+1)//2))
            self.assertLess(self.lib.pc_dtmf_asset_state_bytes(rate),KEY)
            self.info(0,rate)
        for key in (12,13,255,0xffffffff):
            self.info(key,8000,KEY);self.load_asset(key,8000,KEY)
        self.info(0,8000,SMALL,capacity=63)
        self.info(0,8000,SMALL,work_capacity=95)
        self.info(0,8000,capacity=64,work_capacity=96)
        size=self.lib.pc_dtmf_asset_state_bytes(8000)
        self.load_asset(0,8000,SMALL,state_capacity=size-1)
        self.load_asset(0,8000,SMALL,capacity=7999)
        self.load_asset(0,8000,SMALL,work_capacity=95)
        self.load_asset(0,8000,state_capacity=size,capacity=8000,work_capacity=96)
        self.load_asset(12,0,KEY,raw=b"",capacity=0,state_capacity=0,work_capacity=0)
        out=Buffer(8077,fill=0xCC);work=Buffer(96,fill=0x55)
        self.assertEqual(self.lib.pc_dtmf_asset_wav(self.pack.ptr,self.pack.size,0,
            out.ptr,out.size,work.ptr,work.size),SMALL)
        self.assertEqual(out.bytes(),b"\xCC"*8077);self.assertEqual(work.bytes(),b"\x55"*96)

    def test_06_abi_guards_aliases_and_unaligned_owner_buffers(self):
        state,out,work=Buffer(305,fill=0x55),Buffer(8017,fill=0xCC),Buffer(112,fill=0x77)
        def call(packptr=self.pack.ptr,packsize=self.pack.size,sp=None,ss=None,op=None,osize=None,wp=None,ws=None):
            return self.lib.pc_dtmf_asset_load(packptr,packsize,0,8000,
                state.ptr if sp is None else sp,state.size if ss is None else ss,
                out.ptr if op is None else op,out.size if osize is None else osize,
                work.ptr if wp is None else wp,work.size if ws is None else ws)
        self.assertEqual(call(packptr=None),2<<32)
        self.assertEqual(call(packsize=EXTENT+1),1<<32)
        self.assertEqual(call(packptr=C.c_void_p(MASK-7)),3<<32)
        self.assertEqual(call(sp=self.pack.ptr,ss=292),4<<32)
        self.assertEqual(call(op=self.pack.ptr,osize=8000),4<<32)
        self.assertEqual(call(wp=state.ptr,ws=96),4<<32)
        self.assertEqual(call(op=C.c_void_p(MASK-3),osize=8),3<<32)
        self.assertEqual(state.bytes(),b"\x55"*305)
        self.assertEqual(out.bytes(),b"\xCC"*8017)
        self.assertEqual(work.bytes(),b"\x77"*112)
        self.assertEqual(self.pack.bytes(),self.raw)
        pack=Buffer(b"!"+self.raw+b"?")
        size=self.lib.pc_dtmf_asset_state_bytes(8000)
        s,o,w=Buffer(size+2,fill=0x55),Buffer(8002,fill=0xCC),Buffer(98,fill=0x77)
        status=self.lib.pc_dtmf_asset_load(C.c_void_p(pack.ptr.value+1),96936,0,8000,
            C.c_void_p(s.ptr.value+1),size,C.c_void_p(o.ptr.value+1),8000,C.c_void_p(w.ptr.value+1),96)
        self.assertEqual(status,8000)
        self.assertEqual(o.bytes(),b"\xCC"+self.raw[78:8078]+b"\xCC")
        self.assertEqual(s.bytes()[:1]+s.bytes()[-1:],b"\x55\x55")
        self.assertEqual(w.bytes(),b"\x77"*98)
        for item in (state,out,work,pack,s,o,w):item.assert_canaries()

if __name__=="__main__":
    unittest.main(verbosity=2)
