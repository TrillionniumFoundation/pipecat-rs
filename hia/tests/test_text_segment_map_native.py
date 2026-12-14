"""Native, original-Rust-backed TextSegmentMap lifecycle and failure gates."""
from __future__ import annotations
import base64,ctypes as C,hashlib,json,os,struct,subprocess,sys,time,unittest,zlib
from pathlib import Path
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from native import Buffer,load_module
import build_text_segment_map_oracle as original
import text_segment_map_cases as definitions
ROOT=HERE.parents[1]
DATA=HERE/"data/text_segment_map_original.json"
STATE=528672
WORK=622848
UTF8=0x80000001
SMALL=0x80000002
PROFILE=0x80000003
ARGUMENT=0x80000004
STATE_ERROR=0x80000018
def digest(path):return hashlib.sha256(Path(path).read_bytes()).hexdigest()
def serial(value):return json.dumps(value,sort_keys=True,separators=(",",":"),ensure_ascii=True).encode()
def ptr(buffer,offset=0):return C.c_void_p(buffer.ptr.value+offset)
def snapshot_values(data):
    h=struct.unpack_from("<16Q",data);pos=128;texts=[]
    for n in h[12:15]:texts.append(data[pos:pos+n]);pos+=n
    rows=[]
    for _ in range(h[11]):
        r=struct.unpack_from("<7Q",data,pos);pos+=56
        a=data[pos:pos+r[5]];pos+=r[5];b=data[pos:pos+r[6]];pos+=r[6]
        rows.append((r[:5],a,b))
    overflow=data[pos:pos+h[6]] if h[5] else None
    return h,texts,rows,overflow

class SegmentMapNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("text/segment_map")
        cls.cases=definitions.cases()
        cls.fixture=json.loads(DATA.read_text())
        f=cls.fixture;r=f["oracle_receipt"]
        if (f["schema"]!="pipecat.hia.text-segment-map-original-fixture.v1"
            or f["recorder_sha256"]!=digest(HERE/"generate_text_segment_map_original.py")
            or f["definitions_sha256"]!=digest(definitions.__file__)
            or f["source_trace_sha256"]!=digest(definitions.SOURCE_TRACES)
            or f["cases_sha256"]!=hashlib.sha256(serial(cls.cases)).hexdigest()
            or f["case_count"]!=len(cls.cases)
            or r["original_sources"]!=original.source_hashes()
            or r["original_lock_sha256"]!=digest(original.LOCK)
            or r["adapter_sha256"]!=digest(original.ADAPTER)
            or r["builder_sha256"]!=digest(original.__file__)
            or r["char_to_byte_extraction"]!=original.extracted_string()[1]
            or r["rust_release"]!=original.RELEASE
            or r["production_dependency"] is not False):
            raise AssertionError("original TextSegmentMap fixture binding changed")
        packages=original.locked_packages()
        for row in r["dependencies"]:
            if packages.get((row["name"],row["version"]))!=(row.get("source"),row.get("checksum")):
                raise AssertionError("original fixture dependency changed")
        payload=zlib.decompress(base64.b64decode(f["rows_zlib_base64"],validate=True))
        if hashlib.sha256(payload).hexdigest()!=f["payload_sha256"]:
            raise AssertionError("original snapshot payload changed")
        cls.rows=json.loads(payload)
        if len(cls.rows)!=len(cls.cases):raise AssertionError("fixture case count changed")
        cls.oracle=original.load(os.environ["PIPECAT_SEGMENT_MAP_ORACLE"]) if os.environ.get("PIPECAT_SEGMENT_MAP_ORACLE") else None
        cls.live_calls=cls.native_events=cls.snapshots=0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(segment_map_live_original=bool(cls.oracle),cases=len(cls.cases),
            native_events=cls.native_events,native_snapshots=cls.snapshots,
            live_original_calls=cls.live_calls,fixture_events=cls.fixture["event_count"],
            fixture_snapshots=cls.fixture["snapshot_count"])),flush=True)

    def create(self,case,capacity=STATE,work_size=WORK):
        p=Buffer(definitions.packet(case));s=Buffer(capacity,fill=0xa5);w=Buffer(work_size,fill=0x6d)
        status=self.lib.pc_text_segment_map_create(p.ptr,p.size,s.ptr,s.size,w.ptr,w.size)
        for item in (p,s,w):item.assert_canaries()
        self.assertEqual(p.bytes(),definitions.packet(case))
        return status,s,w,p

    def snap(self,state,expected=None):
        size=1048576 if expected is None else len(expected)+19
        o=Buffer(size,fill=0xcd)
        n=self.lib.pc_text_segment_map_snapshot(state.ptr,state.size,o.ptr,o.size)
        self.assertLess(n,0x80000000,hex(n));o.assert_canaries();state.assert_canaries()
        raw=C.string_at(o.ptr,n)
        self.assertEqual(C.string_at(ptr(o,n),size-n),bytes([0xcd])*(size-n))
        if expected is not None:self.assertEqual(raw,expected)
        type(self).snapshots+=1
        return raw

    def event(self,state,work,operation,word):
        p=Buffer(word.encode() if isinstance(word,str) else word)
        if operation=="reset":r=self.lib.pc_text_segment_map_reset(state.ptr,state.size)
        elif operation=="belongs":r=self.lib.pc_text_segment_map_belongs(state.ptr,state.size,p.ptr,p.size)
        else:r=self.lib.pc_text_segment_map_advance(state.ptr,state.size,p.ptr,p.size,work.ptr,work.size)
        for b in (state,work,p):b.assert_canaries()
        type(self).native_events+=1
        return r

    def oracle_snapshot(self,handle,expected):
        out=C.create_string_buffer(len(expected)+1)
        n=self.oracle.oracle_segment_snapshot(handle,out,len(out))
        type(self).live_calls+=1
        self.assertEqual(n,len(expected));self.assertEqual(out.raw[:n],expected)

    def test_01_original_corpus_every_constructor_event_and_snapshot(self):
        for case,control in zip(self.cases,self.rows,strict=True):
            with self.subTest(name=case["name"]):
                status,s,w,p=self.create(case)
                self.assertEqual(status,control["status"])
                handle=C.c_uint64()
                if self.oracle:
                    expected=self.oracle.oracle_segment_create(p.ptr,p.size,C.byref(handle))
                    type(self).live_calls+=1;self.assertEqual(status,expected)
                try:
                    if status:
                        self.assertEqual(s.bytes(),bytes([0xa5])*s.size);continue
                    expected=bytes.fromhex(control["initial"]);self.snap(s,expected)
                    if self.oracle:self.oracle_snapshot(handle,expected)
                    for (op,word),(expected_status,hex_snapshot) in zip(case["steps"],control["events"],strict=True):
                        before=s.bytes() if op=="belongs" or expected_status>=0x80000000 else None
                        result=self.event(s,w,op,word);self.assertEqual(result,expected_status)
                        if before is not None:self.assertEqual(s.bytes(),before)
                        expected=bytes.fromhex(hex_snapshot);self.snap(s,expected)
                        if self.oracle:
                            word=word.encode();buf=C.create_string_buffer(word)
                            actual=self.oracle.oracle_segment_event(handle,{"advance":0,"reset":1,"belongs":2}[op],buf,len(word))
                            type(self).live_calls+=1;self.assertEqual(actual,result)
                            self.oracle_snapshot(handle,expected)
                finally:
                    if self.oracle and handle.value:self.oracle.oracle_segment_drop(handle)

    def test_02_owned_texts_reset_overflow_clear_and_reinitialize(self):
        case=dict(tts="Hello",original="Hello",llm="<b>Hello</b>")
        status,s,w,p=self.create(case);self.assertEqual(status,0)
        initial=s.bytes();first=self.snap(s)
        C.memset(p.ptr,0,p.size)
        self.assertEqual(self.snap(s),first)
        self.assertEqual(self.event(s,w,"advance","HelloExtra"),0)
        h,texts,rows,over=snapshot_values(self.snap(s))
        self.assertEqual(over,b"Extra");self.assertEqual(h[0],5);self.assertTrue(h[10])
        self.assertEqual(self.event(s,w,"reset",""),0);self.assertEqual(s.bytes(),initial)
        used=struct.unpack_from("<Q",initial,8)[0]
        self.assertEqual(self.lib.pc_text_segment_map_clear(s.ptr,s.size),0)
        self.assertEqual(s.bytes()[:used],bytes(used));self.assertEqual(s.bytes()[used:],initial[used:])
        untouched=s.bytes()
        self.assertEqual(self.event(s,w,"advance","Hello"),STATE_ERROR);self.assertEqual(s.bytes(),untouched)
        request=Buffer(definitions.packet(case))
        self.assertEqual(self.lib.pc_text_segment_map_create(request.ptr,request.size,s.ptr,s.size,w.ptr,w.size),0)
        self.assertEqual(self.snap(s),first);s.assert_canaries()

    def test_03_constructor_capacity_workspace_and_retry_are_atomic(self):
        case=dict(tts="forty two dollars",original="$42",llm="<card>$42</card>")
        rc,s,w,p=self.create(case);self.assertEqual(rc,0)
        used=struct.unpack_from("<Q",s.bytes(),8)[0]
        rc,small,work,_=self.create(case,used-1)
        self.assertEqual(rc,SMALL);self.assertEqual(small.bytes(),bytes([0xa5])*(used-1))
        rc,exact,_,_=self.create(case,used);self.assertEqual(rc,0)
        self.assertEqual(self.snap(exact),self.snap(s))
        rc,refused,_,_=self.create(case,STATE,WORK-1)
        self.assertEqual(rc,SMALL);self.assertEqual(refused.bytes(),bytes([0xa5])*STATE)
        self.assertEqual(self.lib.pc_text_segment_map_create(p.ptr,p.size,refused.ptr,refused.size,w.ptr,w.size),0)
        self.assertEqual(self.snap(refused),self.snap(s))

    def test_04_word_limits_utf8_workspace_and_empty_event_atomicity(self):
        limits=list(definitions.DEFAULT);limits[3]=5
        rc,s,w,_=self.create(dict(tts="Hello world",original="Hello world",limits=limits));self.assertEqual(rc,0)
        self.assertEqual(self.event(s,w,"advance","HelloExtra"),0x80000014)
        before=s.bytes()
        for raw in (b"\xff",b"\xc0\xaf",b"\xed\xa0\x80",b"\xe2\x82",b"\xf4\x90\x80\x80",b"A"*6+b"\xff"):
            self.assertEqual(self.event(s,w,"advance",raw),UTF8);self.assertEqual(s.bytes(),before)
            self.assertEqual(self.event(s,w,"belongs",raw),UTF8);self.assertEqual(s.bytes(),before)
        short=Buffer(292,fill=0x55)
        self.assertEqual(self.event(s,short,"advance","Hello"),SMALL);self.assertEqual(s.bytes(),before)
        exact=Buffer(293,fill=0x55)
        self.assertEqual(self.event(s,exact,"advance","Hello"),0)
        self.assertEqual(self.event(s,exact,"advance",""),0)
        h,_,_,over=snapshot_values(self.snap(s));self.assertEqual(h[4],2**64-1);self.assertIsNone(over)

    def test_05_snapshot_and_default_packet_short_outputs_never_change(self):
        rc,s,w,p=self.create(dict(tts="é world",original="é world"));self.assertEqual(rc,0)
        expected=self.snap(s)
        for capacity in (0,len(expected)-1):
            out=Buffer(capacity,fill=0x7b);before=s.bytes()
            self.assertEqual(self.lib.pc_text_segment_map_snapshot(s.ptr,s.size,out.ptr,out.size),SMALL)
            self.assertEqual(out.bytes(),bytes([0x7b])*capacity);self.assertEqual(s.bytes(),before)
            out.assert_canaries()
        exact=Buffer(len(expected),fill=0x7b)
        self.assertEqual(self.lib.pc_text_segment_map_snapshot(s.ptr,s.size,exact.ptr,exact.size),len(expected))
        self.assertEqual(exact.bytes(),expected)
        short=Buffer(135,fill=0x93)
        self.assertEqual(self.lib.pc_text_segment_map_default_packet(short.ptr,short.size),SMALL)
        self.assertEqual(short.bytes(),bytes([0x93])*135)
        out=Buffer(144,fill=0x93)
        self.assertEqual(self.lib.pc_text_segment_map_default_packet(out.ptr,out.size),136)
        self.assertEqual(out.bytes()[136:],bytes([0x93])*8)
        empty=Buffer(out.bytes()[:136]);state=Buffer(STATE);work=Buffer(WORK)
        self.assertEqual(self.lib.pc_text_segment_map_create(empty.ptr,empty.size,state.ptr,state.size,work.ptr,work.size),0)
        h,texts,rows,_=snapshot_values(self.snap(state));self.assertEqual(texts,[b"",b"",b""]);self.assertEqual(rows,[]);self.assertTrue(h[10])

    def test_06_malformed_packet_profiles_and_utf8_leave_state_unchanged(self):
        base=bytearray(definitions.packet(dict(tts="hello",original="hello")))
        variants=[]
        for offset,value,status in [(0,0,ARGUMENT),(8,2,ARGUMENT),(16,2,ARGUMENT),
             (72,2**64-2,ARGUMENT),(80,2**64-1,ARGUMENT),(24,65537,PROFILE),
             (32,4097,PROFILE),(40,4097,PROFILE),(48,4097,PROFILE),(56,4000001,PROFILE),(64,4097,PROFILE),
             (128,1,ARGUMENT),(24,0,0x80000010)]:
            b=bytearray(base);struct.pack_into("<Q",b,offset,value);variants.append((b,status))
        for raw in (b"\xff",b"\xc0\x80",b"\xed\xa0\x80",b"\xf5\x80\x80\x80"):
            b=bytearray(base);off=struct.unpack_from("<Q",b,72)[0];b[off:off+len(raw)]=raw;variants.append((b,UTF8))
        variants.append((base[:135],ARGUMENT))
        for data,expected in variants:
            p=Buffer(data);s=Buffer(STATE,fill=0xb2);w=Buffer(WORK,fill=0x99)
            self.assertEqual(self.lib.pc_text_segment_map_create(p.ptr,p.size,s.ptr,s.size,w.ptr,w.size),expected)
            self.assertEqual(s.bytes(),bytes([0xb2])*STATE)
            for item in (p,s,w):item.assert_canaries()
        p=Buffer(variants[-2][0]);zero=Buffer(0);work=Buffer(0)
        self.assertEqual(self.lib.pc_text_segment_map_create(p.ptr,p.size,zero.ptr,0,work.ptr,0),UTF8)

    def test_07_invalid_state_layout_utf8_and_scalar_boundaries_fail_atomically(self):
        rc,s,w,_=self.create(dict(tts="é café",original="é café"));self.assertEqual(rc,0)
        good=s.bytes();table=struct.unpack_from("<Q",good,64)[0]
        corrupt=[]
        for off,value in [(0,0),(8,2**64-1),(64,0),(72,4097),(104,4097),(160,4096),(168,65537),
                          (184,65537),(192,65537),(200,65537),(208,4096),(224,4097),(240,2),(256,0)]:
            b=bytearray(good);struct.pack_into("<Q",b,off,value);corrupt.append(bytes(b))
        b=bytearray(good);b[288]=0xff;corrupt.append(bytes(b))
        b=bytearray(good);start=struct.unpack_from("<Q",b,table)[0];struct.pack_into("<Q",b,table+8,start+1);corrupt.append(bytes(b))
        for data in corrupt:
            state=Buffer(data);before=state.bytes();out=Buffer(256,fill=0xa1)
            self.assertEqual(self.event(state,w,"advance","é"),STATE_ERROR)
            self.assertEqual(self.event(state,w,"belongs","é"),STATE_ERROR)
            self.assertEqual(self.lib.pc_text_segment_map_snapshot(state.ptr,state.size,out.ptr,out.size),STATE_ERROR)
            self.assertEqual(out.bytes(),bytes([0xa1])*256)
            self.assertEqual(self.lib.pc_text_segment_map_reset(state.ptr,state.size),STATE_ERROR)
            self.assertEqual(self.lib.pc_text_segment_map_clear(state.ptr,state.size),STATE_ERROR)
            self.assertEqual(state.bytes(),before);state.assert_canaries()

    def test_08_abi_extents_null_wrap_mutable_alias_and_readonly_alias(self):
        rc,s,w,p=self.create(dict(tts="Hello world",original="Hello world"));self.assertEqual(rc,0)
        before=s.bytes()
        self.assertEqual(self.lib.pc_text_segment_map_create(p.ptr,1048577,s.ptr,s.size,w.ptr,w.size),1<<32)
        self.assertEqual(self.lib.pc_text_segment_map_create(None,p.size,s.ptr,s.size,w.ptr,w.size),2<<32)
        self.assertEqual(self.lib.pc_text_segment_map_create(C.c_void_p(2**64-8),16,s.ptr,s.size,w.ptr,w.size),3<<32)
        self.assertEqual(self.lib.pc_text_segment_map_create(p.ptr,p.size,s.ptr,s.size,s.ptr,s.size),4<<32)
        self.assertEqual(self.lib.pc_text_segment_map_advance(s.ptr,s.size,ptr(s,288),5,w.ptr,w.size),4<<32)
        self.assertEqual(self.lib.pc_text_segment_map_snapshot(s.ptr,s.size,ptr(s,288),100),4<<32)
        self.assertEqual(self.lib.pc_text_segment_map_belongs(s.ptr,s.size,ptr(s,288),5),1)
        self.assertEqual(s.bytes(),before)
        for item in (s,w,p):item.assert_canaries()
        empty=Buffer(0)
        self.assertEqual(self.lib.pc_text_segment_map_snapshot(None,0,empty.ptr,0),STATE_ERROR)
        self.assertEqual(self.lib.pc_text_segment_map_default_packet(None,0),SMALL)

    def test_09_unaligned_packets_state_workspace_and_outputs(self):
        case=dict(tts="你好 café",original="你好 café",llm="<b>你好 café</b>")
        rc,s,w,p=self.create(case);self.assertEqual(rc,0);expected=self.snap(s)
        raw=definitions.packet(case)
        source=Buffer(b"\x91"+raw+b"\x92");state=Buffer(STATE+2,fill=0x53);work=Buffer(WORK+2,fill=0x54)
        self.assertEqual(self.lib.pc_text_segment_map_create(ptr(source,1),len(raw),ptr(state,1),STATE,ptr(work,1),WORK),0)
        out=Buffer(len(expected)+2,fill=0x55)
        self.assertEqual(self.lib.pc_text_segment_map_snapshot(ptr(state,1),STATE,ptr(out,1),len(expected)),len(expected))
        self.assertEqual(out.bytes(),b"\x55"+expected+b"\x55")
        word=Buffer(b"\x99"+ "你好".encode()+b"\x98")
        self.assertEqual(self.lib.pc_text_segment_map_advance(ptr(state,1),STATE,ptr(word,1),6,ptr(work,1),WORK),0)
        self.assertEqual(self.event(s,w,"advance","你好"),0);expected=self.snap(s)
        out=Buffer(len(expected)+2,fill=0x55)
        self.assertEqual(self.lib.pc_text_segment_map_snapshot(ptr(state,1),STATE,ptr(out,1),len(expected)),len(expected))
        self.assertEqual(out.bytes(),b"\x55"+expected+b"\x55")
        self.assertEqual(state.bytes()[0],0x53);self.assertEqual(state.bytes()[-1],0x53)
        self.assertEqual(work.bytes()[0],0x54);self.assertEqual(work.bytes()[-1],0x54)
        for item in (source,state,work,out,word):item.assert_canaries()

    def test_10_fixed_budget_direct_native_receipt_and_deterministic_author(self):
        from native import _build
        assembled,_=_build.module_inputs(ROOT/"hia/text/segment_map.hia",ROOT/"hia")
        lines=assembled.decode().splitlines()
        self.assertLessEqual(len(lines),16384)
        self.assertLessEqual(sum(line.startswith("fn ") for line in lines),128)
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used","rust_reference_required"):
            self.assertFalse(claims[key],key)
        hepta=os.environ.get("PIPECAT_HEPTA_ROOT")
        if hepta:
            run=subprocess.run([sys.executable,"-I","-B",str(ROOT/"hia/text/generate_segment_map.py"),"--hepta",hepta,"--check"],
                cwd=ROOT,capture_output=True,text=True,timeout=120)
            self.assertEqual(run.returncode,0,run.stderr+run.stdout)
            info=json.loads(run.stdout)
            self.assertLessEqual(info["closure_functions"],128);self.assertLessEqual(info["closure_lines"],16384)
            self.assertLessEqual(info["max_block_parameters"],16)
        start=time.perf_counter()
        rc,s,w,p=self.create(dict(tts="<"*65536,original="<"*65536))
        self.assertEqual(rc,0);self.assertEqual(self.event(s,w,"belongs","<"),1)
        self.snap(s)
        print(json.dumps(dict(segment_map_unclosed_64k_native_seconds=time.perf_counter()-start,
            generator_reproduced=bool(hepta))),flush=True)

if __name__=="__main__":unittest.main()
