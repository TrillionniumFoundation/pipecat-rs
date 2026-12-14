"""Actual-original Unicode folding, markup filtering and scalar cursor qualification."""
from __future__ import annotations
import base64
import ctypes as C
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import struct
import time
import unittest
import zlib
from native import Buffer,HIA_ROOT,load_module
import build_alnum_oracle as original
from alnum_cases import cases,unicode_batches,definitions_digest

HERE=Path(__file__).resolve().parent
DATA=HIA_ROOT/"text/data/alnum_unicode.json"
FIXTURE=HERE/"data/alnum_original.json"
ERROR,SMALL,PROFILE,ARGUMENT=0x80000001,0x80000002,0x80000003,0x80000004
EXTENT,FILL,MAX=(1<<20),0xd3,(1<<64)-1
OPERATIONS=("pc_text_strip_trailing_punctuation","pc_text_fold_typography",
    "pc_text_fold_for_matching","pc_text_alnum_only","pc_text_has_alnum",
    "pc_text_advance_by_chars","pc_text_advance_by_alnums")

def controls():
    fixture=json.loads(FIXTURE.read_text());data=json.loads(DATA.read_text())
    if (fixture["schema"]!="pipecat.hia.alnum-original.v1"
        or fixture["original_sources"]!=original.source_hashes()
        or fixture["original_lock_sha256"]!=original.digest(original.LOCK)
        or fixture["adapter_sha256"]!=original.digest(original.ADAPTER)
        or fixture["builder_sha256"]!=original.digest(original.__file__)
        or fixture["recorder_sha256"]!=original.digest(HERE/"generate_alnum_original.py")
        or fixture["cases_sha256"]!=original.digest(HERE/"alnum_cases.py")
        or fixture["definitions_sha256"]!=definitions_digest()
        or fixture["unicode_data_sha256"]!=original.digest(DATA)
        or fixture["oracle_receipt"]["original_sources"]!=original.source_hashes()
        or fixture["oracle_receipt"]["production_dependency"] is not False
        or fixture["oracle_receipt"]["rust_release"]!=original.RELEASE
        or data["original_sources"]!=original.source_hashes()
        or data["original_lock_sha256"]!=original.digest(original.LOCK)
        or data["adapter_sha256"]!=original.digest(original.ADAPTER)
        or data["builder_sha256"]!=original.digest(original.__file__)
        or data["unicode_versions"]!={"original_categories":"15.0.0",
             "rust_lowercase":"17.0.0","unicode_normalization_nfd":"17.0.0"}
        or data["scalar_count"]!=1112064):
        raise AssertionError("actual-original alnum controls/source provenance changed")
    payload=zlib.decompress(base64.b64decode(fixture["cases_zlib_base64"],validate=True))
    if hashlib.sha256(payload).hexdigest()!=fixture["payload_sha256"]:
        raise AssertionError("original retained case bytes changed")
    rows=json.loads(payload);definitions=cases()
    if len(rows)!=fixture["case_count"] or len(rows)!=len(definitions):
        raise AssertionError("original case inventory changed")
    for definition,row in zip(definitions,rows):
        if (row["label"]!=definition["label"] or bytes.fromhex(row["text"]).decode()!=definition["text"]
            or [cursor[:2] for cursor in row["cursors"]]!=definition["cursors"]):
            raise AssertionError("original case inputs changed")
    return fixture,data,rows

class AlnumNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("text/alnum")
        cls.fixture,cls.data,cls.rows=controls()
        path=os.environ.get("PIPECAT_ALNUM_ORACLE")
        cls.oracle=original.load(path) if path else None
        cls.calls=cls.live_calls=cls.scalar_calls=cls.scalar_blocks=0
        cls.large_profile_seconds=0.0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(alnum_live_original=cls.oracle is not None,
            text_cursor_calls=cls.calls,live_original_text_cursor_calls=cls.live_calls,
            full_valid_unicode_scalars=cls.scalar_calls,
            live_original_scalar_blocks=cls.scalar_blocks,
            retained_cases=len(cls.rows),retained_cursor_pairs=sum(len(r["cursors"]) for r in cls.rows),
            unicode_text_batches=cls.fixture["unicode_text_batches"]["batch_count"],
            native_large_profile_seconds=cls.large_profile_seconds),sort_keys=True),flush=True)

    def invoke(self,operation,raw,start=0,amount=0,*,capacity=None,expected=None,live=True):
        if capacity is None:capacity=21 if operation>=5 else max(32,len(raw)*2+17)
        source,out=Buffer(raw),Buffer(capacity,fill=FILL)
        function=getattr(self.lib,OPERATIONS[operation])
        if operation==4:answer=function(source.ptr,source.size)
        elif operation>=5:answer=function(source.ptr,source.size,start,amount,out.ptr,out.size)
        else:answer=function(source.ptr,source.size,out.ptr,out.size)
        self.assertEqual(answer>>32,0,(operation,answer))
        if expected is not None:self.assertEqual(answer,expected,(operation,start,amount))
        used=(8 if operation>=5 else (0 if operation==4 else answer)) if answer<ERROR else 0
        value=out.bytes()[:used]
        self.assertEqual(out.bytes()[used:],bytes([FILL])*(capacity-used))
        self.assertEqual(source.bytes(),raw)
        for buffer in (source,out):buffer.assert_canaries()
        if self.oracle and live:
            other=Buffer(capacity,fill=FILL)
            result=self.oracle.oracle_alnum_text(operation,source.ptr,source.size,
                start,amount,other.ptr,other.size)
            self.assertEqual(result,answer,(operation,start,amount))
            self.assertEqual(other.bytes(),out.bytes())
            self.assertEqual(source.bytes(),raw)
            source.assert_canaries();other.assert_canaries()
            type(self).live_calls+=1
        type(self).calls+=1
        return answer,value

    def test_01_all_unicode_scalar_records_against_original_digest_and_live_original(self):
        digest=hashlib.sha256()
        for start in range(0,0x110000,16384):
            count=min(16384,0x110000-start);records=bytearray()
            for cp in range(start,start+count):
                if 0xd800<=cp<=0xdfff:
                    records.extend(bytes([255])*16);continue
                record=struct.pack("<4I",self.lib.pc_text_alnum_class(cp),
                    self.lib.pc_text_alnum_fold_scalar(cp,1),
                    self.lib.pc_text_alnum_fold_scalar(cp,2),
                    self.lib.pc_text_alnum_fold_scalar(cp,0))
                records.extend(record);digest.update(record);type(self).scalar_calls+=1
            if self.oracle:
                other=Buffer(count*16,fill=FILL)
                self.assertEqual(self.oracle.oracle_alnum_scalars(start,count,other.ptr,other.size),count*16)
                self.assertEqual(bytes(records),other.bytes(),("scalar block",start))
                other.assert_canaries();type(self).scalar_blocks+=1
        self.assertEqual(type(self).scalar_calls,1112064)
        self.assertEqual(digest.hexdigest(),self.data["scalar_record_sha256"])
        self.assertEqual(self.lib.pc_text_alnum_unicode_version(),150000)
        for cp in (0xd800,0xdfff,0x110000,0xffffffff):
            self.assertEqual(self.lib.pc_text_alnum_class(cp),ERROR)
            for mode in (0,1,2):self.assertEqual(self.lib.pc_text_alnum_fold_scalar(cp,mode),ERROR)
        self.assertEqual(self.lib.pc_text_alnum_fold_scalar(65,3),ARGUMENT)

    def test_02_all_unicode_utf8_batches_against_retained_and_live_original(self):
        hashes=[hashlib.sha256() for _ in range(5)];count=0
        for start,text in unicode_batches():
            count+=1;raw=text.encode()
            for operation in range(5):
                answer,value=self.invoke(operation,raw)
                self.assertLess(answer,ERROR,(start,operation))
                if operation<4:value.decode("utf-8")
                hashes[operation].update(struct.pack("<II",answer,len(value))+value)
        self.assertEqual(count,self.fixture["unicode_text_batches"]["batch_count"])
        self.assertEqual([h.hexdigest() for h in hashes],
                         self.fixture["unicode_text_batches"]["operation_sha256"])

    def test_03_all_retained_combinations_and_cursor_positions(self):
        for row in self.rows:
            raw=bytes.fromhex(row["text"])
            for operation in range(4):
                wanted=bytes.fromhex(row["outputs"][operation])
                self.assertEqual(self.invoke(operation,raw,expected=len(wanted))[1],wanted,row["label"])
            self.assertEqual(self.invoke(4,raw,expected=row["has"])[1],b"")
            for start,amount,chars,alnums in row["cursors"]:
                for operation,wanted in ((5,chars),(6,alnums)):
                    answer,value=self.invoke(operation,raw,start,amount,expected=0)
                    self.assertEqual(int.from_bytes(value,"little"),wanted,
                                     (row["label"],operation,start,amount))

    def test_04_specific_per_scalar_folding_and_markup_cursor_contracts(self):
        checks=[(2,"é e\u0301 Ⅰ ʼ","e e\u0301 Ⅰ '"),
                (3,"é e\u0301 Ⅰ ʼ","eeⅰʼ"),
                (2,"가각각","가각각"),
                (2,"神神豈豈","神神豈豈"),
                (0,"hello!? ","hello!? "),
                (0,"hello!?","hello"),
                (1,"‘’ʼ“”–—","'''\"\"--"),
                (3,"a<>b<x>hidden</x>c<unfinished","abhiddencunfinished")]
        for operation,source,wanted in checks:
            self.assertEqual(self.invoke(operation,source.encode())[1],wanted.encode())
        for text,wanted in (("<word>",0),("<word",1),("<>",0),("ʼ",1),("Ⅰ",1),("$😀",0)):
            self.invoke(4,text.encode(),expected=wanted)
        cursors=[("!?a b",0,0,0,2),("<a>z",0,1,4,4),("<>z",0,1,3,3),
                 ("<a",0,1,2,2),("a<z>",0,1,1,1),("a?! b",0,1,1,3),
                 ("a?!\u001c b",0,1,1,3),("é😀!",0,2,2,3),
                 ("<abc>z",2,1,3,3),("a",MAX,MAX,MAX,MAX)]
        for text,start,amount,chars,alnums in cursors:
            for operation,wanted in ((5,chars),(6,alnums)):
                _,raw=self.invoke(operation,text.encode(),start,amount,expected=0)
                self.assertEqual(int.from_bytes(raw,"little"),wanted)

    def test_05_utf8_rejection_is_atomic_even_with_zero_output_capacity(self):
        invalid=[b"\x80",b"\xc0\x80",b"\xed\xa0\x80",b"\xf4\x90\x80\x80",
                 b"abc\xe2\x82",b"A\xff<valid>"]
        for raw in invalid:
            for operation in range(7):
                for capacity in (0,32):
                    self.invoke(operation,raw,capacity=capacity,expected=ERROR)

    def test_06_exact_short_capacity_and_retry_preserve_full_output(self):
        for row in self.rows[:40]:
            raw=bytes.fromhex(row["text"])
            for operation in range(4):
                wanted=bytes.fromhex(row["outputs"][operation]);needed=len(wanted)
                if needed:self.invoke(operation,raw,capacity=needed-1,expected=SMALL)
                self.assertEqual(self.invoke(operation,raw,capacity=needed,expected=needed)[1],wanted)
            for operation in (5,6):
                self.invoke(operation,raw,0,1,capacity=7,expected=SMALL)
                _,value=self.invoke(operation,raw,0,1,capacity=8,expected=0)
                self.assertEqual(len(value),8)
        for operation in range(4):
            self.assertEqual(self.invoke(operation,b"",capacity=0,expected=0)[1],b"")

    def test_07_complete_mib_profile_and_linear_unclosed_markup(self):
        before=time.perf_counter()
        raw=b"A"*EXTENT
        self.assertEqual(self.invoke(0,raw,capacity=EXTENT,expected=EXTENT)[1],raw)
        self.assertEqual(self.invoke(1,raw,capacity=EXTENT,expected=EXTENT)[1],raw)
        for operation in (2,3):
            self.assertEqual(self.invoke(operation,raw,capacity=EXTENT,expected=EXTENT)[1],b"a"*EXTENT)
        # 2-byte capital U+023A lowers to 3-byte U+2C65, exceeding one output extent.
        expansion="Ⱥ".encode()*(EXTENT//2)
        for operation in (2,3):
            self.invoke(operation,expansion,capacity=EXTENT,expected=PROFILE)
        # Original quadratic cursor behavior is compared at 512 openers in the
        # retained corpus. This 1 MiB native complexity check uses the same
        # contract without executing a quadratic original call at this size.
        incomplete=b"<"*(EXTENT-1)+b"A"
        for operation in (5,6):
            _,value=self.invoke(operation,incomplete,0,1,capacity=8,expected=0,live=False)
            self.assertEqual(int.from_bytes(value,"little"),EXTENT)
        angles=b"<>"*(EXTENT//2)
        self.assertEqual(self.invoke(3,angles,capacity=0,expected=0)[1],b"")
        self.invoke(4,angles,capacity=0,expected=0)
        type(self).large_profile_seconds=time.perf_counter()-before

    def test_08_abi_owner_refusal_null_wrap_overlap_and_zero_extents(self):
        source,out=Buffer(b"abcdefgh"),Buffer(32,fill=FILL)
        for operation in (0,1,2,3,5,6):
            function=getattr(self.lib,OPERATIONS[operation])
            args=[source.ptr,source.size]
            if operation>=5:args += [0,1]
            out_at=len(args);args += [out.ptr,out.size]
            trials=[]
            for at in (0,out_at):
                v=list(args);v[at+1]=EXTENT+1;trials.append((1,v))
                v=list(args);v[at]=None;v[at+1]=1;trials.append((2,v))
                v=list(args);v[at]=C.c_void_p((1<<64)-16);v[at+1]=32;trials.append((3,v))
            v=list(args);v[out_at]=source.ptr;v[out_at+1]=1;trials.append((4,v))
            for error,call in trials:
                self.assertEqual(function(*call),error<<32,(operation,error))
                self.assertEqual(source.bytes(),b"abcdefgh")
                self.assertEqual(out.bytes(),bytes([FILL])*32)
                source.assert_canaries();out.assert_canaries()
        function=self.lib.pc_text_has_alnum
        self.assertEqual(function(None,1),2<<32)
        self.assertEqual(function(source.ptr,EXTENT+1),1<<32)
        self.assertEqual(function(C.c_void_p((1<<64)-16),32),3<<32)
        self.assertEqual(function(None,0),0)
        for operation in range(4):
            self.assertEqual(getattr(self.lib,OPERATIONS[operation])(None,0,None,0),0)
        for operation in (5,6):
            self.assertEqual(getattr(self.lib,OPERATIONS[operation])(None,0,MAX,MAX,None,0),SMALL)

    def test_09_unaligned_utf8_output_and_position_records(self):
        raw="ÉʼⅠ!".encode()
        source=C.create_string_buffer(bytes([FILL])+raw+bytes([FILL]))
        src=C.c_void_p(C.addressof(source)+1)
        for operation in (0,1,2,3,5,6):
            expected,value=self.invoke(operation,raw,0,1)
            used=8 if operation>=5 else expected
            owner=C.create_string_buffer(bytes([FILL])*(used+2));out=C.c_void_p(C.addressof(owner)+1)
            function=getattr(self.lib,OPERATIONS[operation])
            if operation>=5:answer=function(src,len(raw),0,1,out,used)
            else:answer=function(src,len(raw),out,used)
            self.assertEqual(answer,expected)
            self.assertEqual(owner.raw[1:used+1],value)
            self.assertEqual(owner.raw[0],FILL);self.assertEqual(owner.raw[used+1],FILL)
            self.assertEqual(source.raw[1:len(raw)+1],raw)
            self.assertEqual(source.raw[0],FILL);self.assertEqual(source.raw[len(raw)+1],FILL)

    def test_10_deterministic_generator_limits_and_native_source_receipt(self):
        path=HIA_ROOT/"text/generate_alnum.py"
        spec=importlib.util.spec_from_file_location("alnum_author",path)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        source,abi,stats=module.materialize()
        self.assertEqual(source,(HIA_ROOT/"text/alnum.hia").read_text())
        self.assertEqual(abi,(HIA_ROOT/"text/alnum.abi.json").read_text())
        self.assertLessEqual(stats["closure_functions"],128)
        self.assertLessEqual(stats["conservative_closure_lines"],16384)
        self.assertEqual(stats["closure_functions"],41)
        self.assertEqual(stats["module_functions"],22)
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for name in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[name])

if __name__=="__main__":
    unittest.main()
