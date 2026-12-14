"""Execute native HIA literal operations against unchanged source-extracted Rust."""
from __future__ import annotations
import ctypes as C
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import struct
import unittest
from native import Buffer,load_module
from build_literal_oracle import load as load_oracle,source_hashes,digest,ADAPTER,extract
from literal_cases import (longest_cases,tag_cases,concat_cases,stream_cases,pack,canonical,
                           NONE,U64_MAX,WHITESPACE,NOT_WHITESPACE)
from generate_literal_original import observe
HERE=Path(__file__).resolve().parent
MAX=1048576
UTF8,FORMAT,RANGE,PROFILE,CAPACITY,STATE,SCALAR=range(0x80000001,0x80000008)

class LiteralNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("text/literal")
        cls.fixture=json.loads((HERE/"data/literal_original.json").read_text())
        f=cls.fixture;extracted,spans=extract()
        if (f.get("schema")!="pipecat.hia.literal-original.v1"
            or f["original_sources"]!=source_hashes()
            or f["adapter_sha256"]!=digest(ADAPTER)
            or f["builder_sha256"]!=digest(HERE/"build_literal_oracle.py")
            or f["recipes_sha256"]!=digest(HERE/"literal_cases.py")
            or f["producer_sha256"]!=digest(HERE/"generate_literal_original.py")
            or f["original_extracted_sha256"]!=hashlib.sha256(extracted).hexdigest()
            or f["original_spans"]!=spans):
            raise AssertionError("literal retained original observations are stale")
        cls.oracle=load_oracle(os.environ["PIPECAT_LITERAL_ORACLE"]) if os.environ.get("PIPECAT_LITERAL_ORACLE") else None
        cls.native_calls=cls.live_calls=cls.scalar_calls=cls.live_scalar_calls=0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(literal_native_calls=cls.native_calls,live_original_calls=cls.live_calls,
            unicode_native_calls=cls.scalar_calls,unicode_live_original_calls=cls.live_scalar_calls,
            retained_counts={k:cls.fixture[k]["count"] for k in ("longest","tags","concat","streams")},
            stream_calls=cls.fixture["streams"]["calls"])))

    def invoke(self,kind,*,source=b"",pool=b"",records=b"",current=NONE,index=0,
               capacity=None,work_size=1043,shift=0):
        if capacity is None:capacity=35 if kind=="tags" else min(MAX,len(pool)+len(records)//12+23)
        saved=[]
        def readonly(raw):
            b=Buffer(b"\x91"*shift+raw+b"\x92"*3);saved.append((b,b.bytes()))
            return [C.c_void_p(b.ptr.value+shift),len(raw)]
        s,p,r=readonly(source),readonly(pool),readonly(records)
        out=Buffer(capacity+shift+3,fill=0xCC)
        work=Buffer(work_size+shift+3,fill=0xA5)
        op=C.c_void_p(out.ptr.value+shift);wp=C.c_void_p(work.ptr.value+shift)
        if kind=="longest":code=self.lib.pc_text_longest_partial(*(s+p+r))
        elif kind=="tags":
            code=self.lib.pc_text_parse_tags(*(s+p+r),current,index,wp,work_size,op,capacity)
        else:code=self.lib.pc_text_concat_parts(*(p+r),op,capacity)
        for b,before in saved:
            self.assertEqual(b.bytes(),before);b.assert_canaries()
        out.assert_canaries();work.assert_canaries()
        self.assertEqual(out.bytes()[:shift],b"\xCC"*shift)
        self.assertEqual(out.bytes()[shift+capacity:],b"\xCC"*3)
        self.assertEqual(work.bytes()[:shift],b"\xA5"*shift)
        self.assertEqual(work.bytes()[shift+work_size:],b"\xA5"*3)
        value=None
        if code>=0x80000000:
            self.assertEqual(out.bytes(),b"\xCC"*(capacity+shift+3))
            self.assertEqual(work.bytes(),b"\xA5"*(work_size+shift+3))
        elif kind=="tags":
            self.assertEqual(code,0)
            tag,reserved,new_index=struct.unpack("<IIQ",out.bytes()[shift:shift+16])
            self.assertEqual(reserved,0);value=[None if tag==NONE else tag,new_index]
            self.assertEqual(out.bytes()[shift+16:shift+capacity],b"\xCC"*(capacity-16))
            self.assertEqual(work.bytes()[shift+1024:shift+work_size],b"\xA5"*(work_size-1024))
        elif kind=="concat":
            value=out.bytes()[shift:shift+code].hex()
            self.assertEqual(out.bytes()[shift+code:shift+capacity],b"\xCC"*(capacity-code))
            self.assertEqual(work.bytes(),b"\xA5"*(work_size+shift+3))
        else:
            value=code
            self.assertEqual(out.bytes(),b"\xCC"*(capacity+shift+3))
            self.assertEqual(work.bytes(),b"\xA5"*(work_size+shift+3))
        type(self).native_calls+=1
        return code,value

    def invoke_row(self,row,**kw):
        pool,records=pack(row)
        return self.invoke(row["kind"],source=row.get("text","").encode(),pool=pool,records=records,
            current=NONE if row.get("current") is None else row["current"],index=row.get("index",0),**kw)

    def retained(self,name,factory):
        retained=self.fixture[name];rows=list(factory());inputs=hashlib.sha256()
        self.assertEqual(len(rows),retained["count"])
        self.assertEqual(len(rows),len(retained["results"]))
        for number,(row,expected) in enumerate(zip(rows,retained["results"])):
            inputs.update(canonical(row)+b"\n")
            code,actual=self.invoke_row(row,shift=number%4)
            self.assertLess(code,0x80000000,(name,number,row))
            self.assertEqual(actual,expected,(name,number,row))
            if self.oracle:
                self.assertEqual(observe(self.oracle,row),expected,("live original",name,number))
                type(self).live_calls+=1
        self.assertEqual(inputs.hexdigest(),retained["inputs_sha256"])

    def test_01_reproducible_hia_generator(self):
        path=HERE.parent/"text/generate_literal.py"
        spec=importlib.util.spec_from_file_location("literal_author_check",path)
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        for name,expected in module.render().items():
            self.assertEqual((path.parent/name).read_text(),expected)
        self.assertFalse(self.lib.hia_receipt["artifacts"]["shared"]["claims"]["fallback_used"])

    def test_02_longest_proper_prefix_original_corpus(self):
        self.retained("longest",longest_cases)

    def test_03_ordered_tag_state_original_corpus(self):
        self.retained("tags",tag_cases)

    def test_04_concat_flags_empty_parts_and_unicode_original_corpus(self):
        self.assertEqual(self.fixture["unicode"]["whitespace"],WHITESPACE)
        self.assertFalse(set(NOT_WHITESPACE)&set(WHITESPACE))
        self.retained("concat",concat_cases)

    def test_05_incremental_tag_state_with_original_results(self):
        inputs=hashlib.sha256();sequences=list(stream_cases())
        self.assertEqual(len(sequences),self.fixture["streams"]["count"])
        calls=0
        for sequence,expected in zip(sequences,self.fixture["streams"]["results"]):
            inputs.update(canonical(sequence)+b"\n");current,index=None,0
            self.assertEqual(len(sequence["prefixes"]),len(expected))
            for text,saved in zip(sequence["prefixes"],expected):
                row=dict(kind="tags",text=text,tags=sequence["tags"],current=current,index=index)
                code,actual=self.invoke_row(row)
                self.assertEqual(code,0);self.assertEqual(actual,saved)
                if self.oracle:
                    self.assertEqual(observe(self.oracle,row),saved);type(self).live_calls+=1
                current,index=actual;calls+=1
        self.assertEqual(calls,self.fixture["streams"]["calls"])
        self.assertEqual(inputs.hexdigest(),self.fixture["streams"]["inputs_sha256"])

    def test_06_sentence_punctuation_all_unicode_scalars(self):
        expected=set(self.fixture["unicode"]["punctuation"]);checked=0
        native=self.lib.pc_text_is_sentence_ending
        oracle=self.oracle.oracle_literal_ending if self.oracle else None
        for cp in range(0x110000):
            if 0xd800<=cp<=0xdfff:continue
            value=int(cp in expected);actual=native(cp)
            if actual!=value:self.fail(("native sentence punctuation",hex(cp),actual,value))
            if oracle and oracle(cp)!=value:self.fail(("original sentence punctuation",hex(cp)))
            checked+=1
        self.assertEqual(checked,self.fixture["unicode"]["valid_scalars"])
        for cp in (0xd800,0xdbff,0xdc00,0xdfff,0x110000,0xffffffff):
            self.assertEqual(native(cp),SCALAR)
            if oracle:self.assertEqual(oracle(cp),SCALAR)
        type(self).scalar_calls+=checked+6
        if oracle:type(self).live_scalar_calls+=checked+6

    def test_07_utf8_and_range_errors_validate_every_record_atomically(self):
        invalid=[b"\x80",b"\xc0\x80",b"\xc1\xbf",b"\xe0\x80\x80",b"\xed\xa0\x80",
                 b"\xf0\x80\x80\x80",b"\xf4\x90\x80\x80",b"\xf5\x80\x80\x80",
                 b"\xf0\x9f\x92",b"\xc2",b"a\xffb"]
        for raw in invalid:
            for kind in ("longest","tags"):
                self.assertEqual(self.invoke(kind,source=raw)[0],UTF8)
            self.assertEqual(self.invoke("longest",pool=raw,records=struct.pack("<II",0,len(raw)))[0],UTF8)
            self.assertEqual(self.invoke("concat",pool=raw,records=struct.pack("<III",0,len(raw),0))[0],UTF8)
            # A later, otherwise unvisited record is still validated before any publication.
            record=struct.pack("<IIII",0,0,0,0)+struct.pack("<IIII",0,0,0,len(raw))
            self.assertEqual(self.invoke("tags",pool=raw,records=record)[0],UTF8)
        for off,length in ((0,1),(1,1)):
            pair=struct.pack("<II",off,length)
            self.assertEqual(self.invoke("longest",pool="é".encode(),records=pair)[0],UTF8)
        for off,length in ((4,0),(0,4),(0xffffffff,0xffffffff),(0xffffffff,0),(2,2)):
            pair=struct.pack("<II",off,length)
            self.assertEqual(self.invoke("longest",pool=b"abc",records=pair)[0],RANGE)
            self.assertEqual(self.invoke("tags",pool=b"abc",records=pair+struct.pack("<II",0,0))[0],RANGE)
            self.assertEqual(self.invoke("concat",pool=b"abc",records=pair+struct.pack("<I",1))[0],RANGE)
        self.assertEqual(self.invoke("longest",pool="é".encode(),records=struct.pack("<II",1,0))[0],0)
        self.assertEqual(self.invoke("concat",pool=b"\xff",records=struct.pack("<III",1,0,0),capacity=0), (0,""))

    def test_08_record_shapes_flags_and_current_tag_validation(self):
        for kind,stride in (("longest",8),("tags",16),("concat",12)):
            for count in (1,stride-1,stride+1):
                self.assertEqual(self.invoke(kind,records=b"\0"*count)[0],FORMAT)
        for flag in (2,0xffffffff):
            self.assertEqual(self.invoke("concat",records=struct.pack("<III",0,0,flag))[0],FORMAT)
        for current,records in ((0,b""),(1,b"\0"*16),(0xfffffffe,b"\0"*16)):
            self.assertEqual(self.invoke("tags",records=records,current=current)[0],STATE)
        self.assertEqual(self.invoke("tags",index=U64_MAX)[1],[None,U64_MAX])

    def test_09_profile_record_and_pattern_limits(self):
        for kind,stride in (("longest",8),("tags",16),("concat",12)):
            self.assertLess(self.invoke(kind,records=b"\0"*(128*stride))[0],0x80000000)
            self.assertEqual(self.invoke(kind,records=b"\0"*(129*stride))[0],PROFILE)
        for size in (256,257):
            raw=b"x"*size;pair=struct.pack("<II",0,size)
            self.assertEqual(self.invoke("longest",source=raw,pool=raw,records=pair)[0],255 if size==256 else PROFILE)
            record=pair+struct.pack("<II",0,0)
            self.assertEqual(self.invoke("tags",source=raw,pool=raw,records=record)[0],0 if size==256 else PROFILE)

    def test_10_capacity_retry_is_atomic_and_empty_output_needs_no_storage(self):
        for n,row in enumerate(concat_cases()):
            if n%73:continue
            code,expected=self.invoke_row(row)
            self.assertLess(code,0x80000000)
            for capacity in sorted(set((0,max(0,code-1),code,code+1))):
                result,actual=self.invoke_row(row,capacity=capacity,shift=1)
                if capacity<code:self.assertEqual(result,CAPACITY)
                else:self.assertEqual((result,actual),(code,expected))
        row=dict(kind="tags",text="<a>",tags=[("<a>","</a>")],current=None,index=0)
        for capacity,work_size in ((0,0),(15,1024),(16,1023),(16,0)):
            self.assertEqual(self.invoke_row(row,capacity=capacity,work_size=work_size)[0],CAPACITY)
        self.assertEqual(self.invoke_row(row,capacity=16,work_size=1024,shift=3), (0,[0,3]))
        # Invalid data is rejected even when output is already too small.
        self.assertEqual(self.invoke("concat",pool=b"\xff",records=struct.pack("<III",0,1,0),capacity=0)[0],UTF8)
        self.assertEqual(self.invoke("concat",pool=b" \t\n",records=struct.pack("<III",0,3,0),capacity=0),(0,""))

    def test_11_one_mib_concat_and_intermediate_profile(self):
        raw=b"x"*MAX;record=struct.pack("<III",0,MAX,1)
        code,value=self.invoke("concat",pool=raw,records=record,capacity=MAX)
        self.assertEqual(code,MAX);self.assertEqual(bytes.fromhex(value),raw)
        self.assertEqual(self.invoke("concat",pool=raw,records=record,capacity=MAX-1)[0],CAPACITY)
        record=struct.pack("<III",0,8192,1)*128
        code,value=self.invoke("concat",pool=raw[:8192],records=record,capacity=MAX,shift=1)
        self.assertEqual(code,MAX);self.assertEqual(bytes.fromhex(value),raw)
        record=struct.pack("<III",0,8192,0)*128
        self.assertEqual(self.invoke("concat",pool=b" "*8192,records=record,capacity=0)[0],PROFILE)
        # Adding a separator after exactly 1 MiB must not wrap the remaining budget.
        record=struct.pack("<III",0,MAX,0)+struct.pack("<III",0,1,0)
        self.assertEqual(self.invoke("concat",pool=raw,records=record,capacity=MAX)[0],PROFILE)
        record=struct.pack("<III",0,MAX,1)+struct.pack("<III",0,1,1)
        self.assertEqual(self.invoke("concat",pool=raw,records=record,capacity=MAX)[0],PROFILE)
        self.assertEqual(self.invoke("concat",pool=b" "*MAX,records=struct.pack("<III",0,MAX,0),capacity=0),(0,""))

    def test_12_linear_matcher_large_text_and_unicode_empty_pattern(self):
        raw=b"a"*MAX
        pool=b"a"*255+b"b"+b"a"*255+b"c"
        records=struct.pack("<IIII",0,256,256,256)
        self.assertEqual(self.invoke("tags",source=raw,pool=pool,records=records),(0,[None,0]))
        raw="🦀".encode()*(MAX//4)
        records=struct.pack("<IIII",0,0,0,4)
        self.assertEqual(self.invoke("tags",source=raw,pool="🦀".encode(),records=records),(0,[0,MAX//4]))
        self.assertEqual(self.invoke("tags",source=raw,pool="🦀".encode(),records=records,index=MAX//4),(0,[0,MAX//4]))
        candidate="🦀".encode()*64
        self.assertEqual(self.invoke("longest",source=raw,pool=candidate,records=struct.pack("<II",0,256))[0],63)

    def test_13_foreign_buffer_rejections_and_readonly_aliases(self):
        lib=self.lib;dummy=Buffer(2048,fill=0xA5);out=Buffer(1040,fill=0xCC)
        z=[None,0]
        self.assertEqual(lib.pc_text_longest_partial(*(z*3)),0)
        self.assertEqual(lib.pc_text_concat_parts(*(z*3)),0)
        for bad,expected in (([None,1],2<<32),([dummy.ptr,MAX+1],1<<32),
                             ([C.c_void_p(U64_MAX),2],3<<32)):
            for index in range(3):
                args=z*3;args[index*2:index*2+2]=bad
                self.assertEqual(lib.pc_text_longest_partial(*args),expected)
            for index in range(3):
                args=z*3;args[index*2:index*2+2]=bad
                self.assertEqual(lib.pc_text_concat_parts(*args),expected)
            for index in range(5):
                buffers=[z,z,z,[dummy.ptr,1024],[out.ptr,16]]
                buffers[index]=bad
                args=sum(buffers[:3],[])+[NONE,0]+sum(buffers[3:],[])
                self.assertEqual(lib.pc_text_parse_tags(*args),expected)
        self.assertEqual(lib.pc_text_parse_tags(*(z*3),NONE,0,None,0,None,0),CAPACITY)
        self.assertEqual(lib.pc_text_parse_tags(*(z*3),NONE,0,dummy.ptr,1024,dummy.ptr,16),4<<32)
        pair=Buffer(struct.pack("<II",0,3));shared=Buffer(b"abc")
        self.assertEqual(lib.pc_text_longest_partial(shared.ptr,2,shared.ptr,3,pair.ptr,8),2)
        part=Buffer(struct.pack("<III",0,3,0))
        self.assertEqual(lib.pc_text_concat_parts(shared.ptr,3,part.ptr,12,shared.ptr,3),4<<32)
        self.assertEqual(lib.pc_text_concat_parts(shared.ptr,3,part.ptr,12,part.ptr,3),4<<32)
        # Exact/partial mutable overlap with each readonly parse input is rejected.
        tag=Buffer(struct.pack("<IIII",0,1,1,1));pool=Buffer(b"ab")
        for position in range(3):
            views=[[shared.ptr,2],[pool.ptr,2],[tag.ptr,16]]
            views[position]=[dummy.ptr,views[position][1]]
            self.assertEqual(lib.pc_text_parse_tags(*sum(views,[]),NONE,0,
                C.c_void_p(dummy.ptr.value+1),1024,out.ptr,16),4<<32)
        for b in (dummy,out,pair,shared,part,tag,pool):b.assert_canaries()
        self.assertEqual(dummy.bytes(),b"\xA5"*2048);self.assertEqual(out.bytes(),b"\xCC"*1040)

if __name__=="__main__":unittest.main()
