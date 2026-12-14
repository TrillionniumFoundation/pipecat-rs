"""Native fixed-resource loader with a rebuilt periodic sinc coefficient cache."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import struct
import unittest
from native import Buffer,HIA_ROOT,load_module
import build_dtmf_assets_oracle as original
from test_dtmf_assets_native import retained_specs,retained_pcm

KEY,SMALL,RATE,PACK,RATIO,FORMAT=[0x80000000+i for i in range(1,7)]
EXTENT=1<<20
FILL=0xD3
FIXTURE=Path(__file__).with_name("data")/"dtmf_assets_original.json"

class DtmfAssetsCachedNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("audio/dtmf_assets_cached")
        cls.direct=load_module("audio/dtmf_assets")
        cls.raw=(HIA_ROOT/"audio/assets/dtmf.pack").read_bytes()
        cls.pack=Buffer(cls.raw)
        cls.fixture=json.loads(FIXTURE.read_text())
        f=cls.fixture
        if (f["schema"]!="pipecat.hia.dtmf-assets-original.v1"
            or f["original_sources"]!=original.source_hashes()
            or f["adapter_sha256"]!=original.digest(original.ADAPTER)
            or f["builder_sha256"]!=original.digest(original.__file__)
            or f["pack_sha256"]!=hashlib.sha256(cls.raw).hexdigest()
            or [r["input"] for r in f["cases"]]!=retained_specs()
            or f["oracle_receipt"]["original_sources"]!=f["original_sources"]
            or f["oracle_receipt"]["production_dependency"] is not False
            or f["oracle_receipt"]["rust_release"]!=original.RELEASE):
            raise AssertionError("retained original asset controls no longer match sources")
        path=os.environ.get("PIPECAT_DTMF_ASSETS_ORACLE")
        cls.oracle=original.load(path) if path else None
        cls.paired=cls.compared=cls.max_error=cls.byte_exact=0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(dtmf_assets_cached_live_original=cls.oracle is not None,
              paired_original_calls=cls.paired,compared_original_samples=cls.compared,
              max_pcm_lsb_error=cls.max_error,direct_hia_exact_cases=cls.byte_exact,
              mandatory_original_cases=len(cls.fixture["cases"])),sort_keys=True),flush=True)

    def close(self,actual,expected):
        self.assertEqual(len(actual),len(expected))
        a=struct.unpack("<"+"h"*(len(actual)//2),actual)
        b=struct.unpack("<"+"h"*(len(expected)//2),expected)
        maximum=max((abs(x-y) for x,y in zip(a,b)),default=0)
        self.assertLessEqual(maximum,1)
        type(self).max_error=max(type(self).max_error,maximum)
        type(self).compared+=len(actual)//2

    def load_asset(self,key,rate,*,raw=None,cache_size=None,capacity=None,work_size=113,expected=None,live=True,direct=False):
        pack=self.pack if raw is None else Buffer(raw)
        plan=self.lib.pc_dtmf_asset_cache_bytes(rate)
        needed=self.direct.pc_dtmf_asset_output_bytes(rate)
        if capacity is None:capacity=(needed if needed<KEY else 0)+17
        if cache_size is None:cache_size=(plan if plan<KEY else 0)+13
        cache=Buffer(bytes((i*19+3)%256 for i in range(cache_size)))
        out=Buffer(capacity,fill=FILL)
        work=Buffer(bytes((i*27+11)%256 for i in range(work_size)))
        initial=(cache.bytes(),work.bytes())
        status=self.lib.pc_dtmf_asset_load_cached(pack.ptr,pack.size,key,rate,
            cache.ptr,cache.size,out.ptr,out.size,work.ptr,work.size)
        if expected is None:expected=needed
        self.assertEqual(status,expected,(key,rate,cache_size,capacity,work_size))
        value=out.bytes()[:status] if status<KEY else None
        if status<KEY:
            used=plan if plan and cache_size>=plan else 0
            self.assertEqual(cache.bytes()[used:],initial[0][used:])
            self.assertEqual(out.bytes()[status:],bytes([FILL])*(capacity-status))
        else:
            self.assertEqual(cache.bytes(),initial[0])
            self.assertEqual(out.bytes(),bytes([FILL])*capacity)
        self.assertEqual(work.bytes(),initial[1])
        self.assertEqual(pack.bytes(),self.raw if raw is None else raw)
        if self.oracle and live and raw is None and work_size>=96:
            other=Buffer(capacity,fill=FILL)
            result=self.oracle.oracle_dtmf_asset_load(key,rate,other.ptr,other.size)
            self.assertEqual(result,status)
            if status<KEY:self.close(value,other.bytes()[:result])
            else:self.assertEqual(other.bytes(),bytes([FILL])*capacity)
            type(self).paired+=1;other.assert_canaries()
        if direct and status<KEY:
            state=Buffer(self.direct.pc_dtmf_asset_state_bytes(rate))
            other=Buffer(capacity,fill=FILL);scratch=Buffer(96)
            result=self.direct.pc_dtmf_asset_load(pack.ptr,pack.size,key,rate,
                state.ptr,state.size,other.ptr,other.size,scratch.ptr,scratch.size)
            self.assertEqual(result,status);self.assertEqual(value,other.bytes()[:result])
            type(self).byte_exact+=1
            for buf in (state,other,scratch):buf.assert_canaries()
        for buf in (pack,cache,out,work):buf.assert_canaries()
        return value

    def test_01_all_mandatory_original_resources(self):
        self.assertEqual(len(self.fixture["cases"]),34)
        for row in self.fixture["cases"]:
            key,rate=row["input"]["key"],row["input"]["rate"]
            with self.subTest(key=key,rate=rate):
                value=self.load_asset(key,rate,direct=rate==8000 or (key==0 and rate==16000))
                self.close(value,retained_pcm(row))

    def test_02_optional_cache_fallback_and_direct_identity(self):
        for rate in (125,16000,48000,8001):
            cached=self.load_asset(2,rate,direct=rate==48000)
            plan=self.lib.pc_dtmf_asset_cache_bytes(rate)
            for size in sorted({0,max(0,plan-1)}):
                self.assertEqual(self.load_asset(2,rate,cache_size=size),cached)
        self.assertEqual(self.lib.pc_dtmf_asset_cache_bytes(8000),0)
        self.assertEqual(self.lib.pc_dtmf_asset_cache_bytes(8001),0)

    def test_03_pack_hash_and_parser_refusal_preserves_all_buffers(self):
        for key in range(12):
            for offset,expected in (((key+1)*8078-1,PACK),(key*8078,FORMAT)):
                raw=bytearray(self.raw);raw[offset]^=1
                self.load_asset(key,16000,raw=bytes(raw),expected=expected)
        for size in (0,8078,len(self.raw)-1,len(self.raw)+1):
            raw=(self.raw+b"x")[:size]
            self.load_asset(0,16000,raw=raw,expected=PACK)
        raw=bytearray(self.raw);raw[-1]^=1
        self.load_asset(0,16000,raw=bytes(raw),expected=PACK)

    def test_04_key_rate_capacity_work_and_atomicity(self):
        for key in (12,13,0xffffffff):self.load_asset(key,16000,expected=KEY)
        for rate,error in ((0,RATE),(1,RATIO),(124,RATIO),(512001,RATIO),(0xffffffff,RATIO)):
            self.assertEqual(self.lib.pc_dtmf_asset_cache_bytes(rate),error)
            self.load_asset(0,rate,expected=error)
        for rate in (8000,16000,8001):
            needed=2*((rate+1)//2)
            for cache_size in (0,2000):
                self.load_asset(0,rate,capacity=needed-1,cache_size=cache_size,expected=SMALL)
                self.load_asset(0,rate,work_size=95,cache_size=cache_size,expected=SMALL,live=False)
        self.load_asset(0,8000,work_size=96,capacity=8000,cache_size=0)

    def test_05_borrowed_owner_rejections_and_unaligned_ranges(self):
        cache,out,work=Buffer(1200,fill=FILL),Buffer(16000,fill=FILL),Buffer(96,fill=FILL)
        args=[self.pack.ptr,self.pack.size,0,16000,cache.ptr,cache.size,out.ptr,out.size,work.ptr,work.size]
        trials=[]
        for at in (0,4,6,8):
            a=list(args);a[at+1]=EXTENT+1;trials.append((1,a))
            a=list(args);a[at]=None;a[at+1]=1;trials.append((2,a))
            a=list(args);a[at]=C.c_void_p((1<<64)-16);a[at+1]=32;trials.append((3,a))
        for a,b in ((0,4),(0,6),(0,8),(4,6),(4,8),(6,8)):
            changed=list(args);changed[b]=changed[a];changed[b+1]=1;trials.append((4,changed))
        before=[buf.bytes() for buf in (self.pack,cache,out,work)]
        for error,call in trials:
            self.assertEqual(self.lib.pc_dtmf_asset_load_cached(*call),error<<32)
            self.assertEqual([buf.bytes() for buf in (self.pack,cache,out,work)],before)
        sizes=[len(self.raw),1152,16000,96]
        owners=[C.create_string_buffer(bytes([FILL])*(n+2)) for n in sizes]
        C.memmove(C.addressof(owners[0])+1,self.raw,len(self.raw))
        ptrs=[C.c_void_p(C.addressof(item)+1) for item in owners]
        result=self.lib.pc_dtmf_asset_load_cached(ptrs[0],sizes[0],0,16000,
            ptrs[1],sizes[1],ptrs[2],sizes[2],ptrs[3],sizes[3])
        self.assertEqual(result,16000)
        row=next(r for r in self.fixture["cases"] if r["input"]==dict(key=0,rate=16000))
        self.close(owners[2].raw[1:16001],retained_pcm(row))
        self.assertEqual(owners[3].raw[1:97],bytes([FILL])*96)
        for owner,n in zip(owners,sizes):
            self.assertEqual(owner.raw[0],FILL);self.assertEqual(owner.raw[n+1],FILL)
        for buf in (self.pack,cache,out,work):buf.assert_canaries()

    def test_06_direct_native_source_receipts(self):
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for field in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[field])

if __name__=="__main__":
    unittest.main()
