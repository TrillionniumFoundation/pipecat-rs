"""Native typed AudioHook admission, exact original controls and borrowed spans."""
from __future__ import annotations
import json, os, struct, sys, time, unittest
from pathlib import Path
from native import Buffer,load_module
from audiohook_control_cases import E,BASE,NAMES,Original,cases,digest,golden,observed_metadata

ORIGINAL=None
REQUIRE="--require-oracle" in sys.argv
if REQUIRE:sys.argv.remove("--require-oracle")
if os.environ.get("PIPECAT_AUDIOHOOK_CONTROL_ORACLE"):
    ORIGINAL=Original(os.environ["PIPECAT_AUDIOHOOK_CONTROL_ORACLE"])
elif REQUIRE:raise RuntimeError("--require-oracle requires PIPECAT_AUDIOHOOK_CONTROL_ORACLE")
COUNT={"native":0,"projected_original":0,"abi_refusals":0}

class AudioHookControl(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("protocol/audiohook_control")
        cls.rows,cls.receipt=golden()

    def run_case(self,source,limit=1048576,*,work_size=None,numeric_size=2128,fields_size=208,out_size=208,live=True):
        work_size=min(1048576,max(32,len(source))+16) if work_size is None else work_size
        src,w,n,f,out=(Buffer(source),Buffer(work_size,fill=0xa5),Buffer(numeric_size,fill=0xb6),
                       Buffer(fields_size,fill=0xc7),Buffer(out_size,fill=0xd8))
        result=self.lib.pc_audiohook_control_parse(src.ptr,src.size,limit,w.ptr,w.size,n.ptr,n.size,f.ptr,f.size,out.ptr,out.size)
        COUNT["native"]+=1
        self.assertEqual(result>>32,0,"unexpected foreign guard refusal")
        for b in (src,w,n,f,out):b.assert_canaries()
        self.assertEqual(src.bytes(),source)
        self.assertEqual(n.bytes()[2112:],b"\xb6"*max(0,numeric_size-2112))
        self.assertEqual(f.bytes()[192:],b"\xc7"*max(0,fields_size-192))
        self.assertEqual(out.bytes()[192:],b"\xd8"*max(0,out_size-192))
        metadata=None
        if result:
            self.assertEqual(out.bytes(),b"\xd8"*out_size)
        else:
            metadata=list(struct.unpack("<24Q",out.bytes()[:192]))
            touched=max(metadata[7],metadata[19])
            self.assertEqual(w.bytes()[touched:],b"\xa5"*(work_size-touched))
        if ORIGINAL and live and result not in (E+2,E+3):
            status,value=ORIGINAL.parse(source,limit)
            self.assertEqual(result,status,source[:120])
            if result==0:
                self.assertEqual(metadata,observed_metadata(source,value))
                rebuilt=[]
                for i,name in enumerate(NAMES):
                    span=metadata[8+i*2]
                    if span:rebuilt.append(json.dumps(name).encode()+b":"+source[span&0xffffffff:span>>32])
                status2,value2=ORIGINAL.parse(b"{"+b",".join(rebuilt)+b"}")
                COUNT["projected_original"]+=1
                self.assertEqual((status2,value2),(0,value))
        return result,metadata

    def test_01_mandatory_original_controls(self):
        inputs=list(cases());self.assertEqual(len(inputs),self.receipt["cases"])
        for (source,limit),row in zip(inputs,self.rows):
            self.assertEqual((digest(source),limit),tuple(row[:2]))
            self.assertEqual(self.run_case(source,limit),(row[2],row[3]),source[:100])

    def test_02_full_limit_ignored_stack(self):
        prefix=BASE[:-1]+b',"unknown":';suffix=b"}";maximum=1048576
        depth=(maximum-len(prefix)-len(suffix)-1)//2
        source=prefix+b"["*depth+b"0"+b"]"*depth+suffix
        source+=b" "*(maximum-len(source))
        result,meta=self.run_case(source,work_size=depth)
        self.assertEqual(result,0);self.assertEqual(meta[7],depth)
        self.assertEqual(self.run_case(source,work_size=depth-1,live=False),(E+3,None))
        self.assertEqual(self.run_case(source,limit=maximum-1),(E+7,None))

    def test_03_original_error_precedence(self):
        inputs=[
          (b'{"version":"1","type":"","seq":0,"id":"","position":"bad"}',E+4),
          (b'{"version":"2","type":"","seq":0,"id":"","position":"bad"}',E+5),
          (b'{"version":"2","type":"ping","seq":1,"id":"s","position":"bad"}',E+6),
          (b'{"version":"1","type":"","seq":0,"id":"","parameters":null}',E+1),
          (BASE[:-1]+b',"unknown":1e9999}',0),
          (BASE[:-1]+b',"parameters":{"x":1e9999}}',E+1),
          (BASE[:-1]+b',"unknown":"\\ud800"}',0),
          (BASE[:-1]+b',"unknown":"\xff"}',E+1),
        ]
        for source,expected in inputs:
            self.assertEqual(self.run_case(source)[0],expected)
            self.assertEqual(self.run_case(source,limit=0),(E+7,None))

    def test_04_capacity_atomicity(self):
        for capacity in range(192):
            self.assertEqual(self.run_case(BASE,work_size=0,numeric_size=0,out_size=capacity,live=False),(E+2,None))
        self.assertEqual(self.run_case(BASE,fields_size=191,live=False),(E+3,None))
        result,meta=self.run_case(BASE,work_size=0,numeric_size=0,fields_size=192,out_size=192)
        self.assertEqual(result,0);self.assertEqual(meta[0],1)
        position=BASE[:-1]+b',"position":"PT1.25S"}'
        self.assertEqual(self.run_case(position,work_size=6,live=False),(E+3,None))
        self.assertEqual(self.run_case(position,numeric_size=2111,live=False),(E+3,None))
        self.assertEqual(self.run_case(position,work_size=7,numeric_size=2112,fields_size=192,out_size=192)[0],0)

    def test_05_full_limit_position(self):
        prefix=BASE[:-1]+b',"position":"PT';suffix=b'1S"}'
        source=prefix+b"0"*(1048576-len(prefix)-len(suffix))+suffix
        result,meta=self.run_case(source)
        self.assertEqual(result,0);self.assertEqual(meta[6],0x3ff0000000000000)
        self.assertEqual(meta[19],1048576-len(prefix)-len(suffix)+4)

    def test_06_spans_default_options_and_parameters(self):
        sources=[
            b'["2","ping",1,null,"s"]',
            b'["2","ping",1,0,"s",null,{}]',
            b'{"\\u0076ersion":"2","type":"p\\u0069ng","seq":1,"id":"\\uD83D\\uDE00","position":"PT-0S"}',
            BASE[:-1]+b',"parameters":{"x":1.234567890123456789,"x":2,"a":[null,3.0]}}',
            BASE[:-1]+b',"clientseq":18446744073709551615,"position":"PT-1e-9999S"}',
        ]
        for source in sources:
            result,meta=self.run_case(source)
            self.assertEqual(result,0)
            self.assertEqual(meta[22:],[0,0])
        _,meta=self.run_case(sources[-1])
        self.assertEqual(meta[3],3);self.assertEqual(meta[5],2**64-1);self.assertEqual(meta[6],1<<63)

    def test_07_foreign_guards_leave_storage_untouched(self):
        buffers=[Buffer(BASE),Buffer(64,fill=0xa5),Buffer(2112,fill=0xb6),Buffer(192,fill=0xc7),Buffer(192,fill=0xd8)]
        def call(ptrs,sizes):
            result=self.lib.pc_audiohook_control_parse(ptrs[0],sizes[0],1048576,
                ptrs[1],sizes[1],ptrs[2],sizes[2],ptrs[3],sizes[3],ptrs[4],sizes[4])
            COUNT["abi_refusals"]+=1
            self.assertEqual(result&0xffffffff,0)
            self.assertNotEqual(result>>32,0)
            for b in buffers:b.assert_canaries()
            self.assertEqual(buffers[1].bytes(),b"\xa5"*64)
            self.assertEqual(buffers[2].bytes(),b"\xb6"*2112)
            self.assertEqual(buffers[3].bytes(),b"\xc7"*192)
            self.assertEqual(buffers[4].bytes(),b"\xd8"*192)
        ptrs=[b.ptr for b in buffers];sizes=[b.size for b in buffers]
        for i in range(5):
            ps=list(ptrs);ss=list(sizes);ss[i]=1048577;call(ps,ss)
            ps=list(ptrs);ps[i]=None;call(ps,sizes)
        for a in range(5):
            for b in range(a+1,5):
                ps=list(ptrs);ss=list(sizes);ps[b]=ps[a];ss[b]=ss[a];call(ps,ss)

    def test_08_direct_machine_code(self):
        artifact=self.lib.hia_receipt["artifacts"]["shared"]
        self.assertEqual(digest(self.lib.hia_artifact.read_bytes()),artifact["artifact_sha256"])
        self.assertTrue(artifact["claims"]["direct_machine_code"])
        for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(artifact["claims"][key])
        self.assertEqual(self.receipt["cases"],6939)

if __name__=="__main__":
    started=time.monotonic()
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(AudioHookControl))
    report={"tests":result.testsRun,"failures":len(result.failures),"errors":len(result.errors),
            "skips":len(result.skipped),"seconds":round(time.monotonic()-started,3),"counts":COUNT,
            "live_original_calls":ORIGINAL.calls if ORIGINAL else 0,"test_sha256":digest(Path(__file__).read_bytes())}
    if os.environ.get("PIPECAT_AUDIOHOOK_CONTROL_REPORT"):
        Path(os.environ["PIPECAT_AUDIOHOOK_CONTROL_REPORT"]).write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,sort_keys=True))
    sys.exit(0 if result.wasSuccessful() and not result.skipped else 1)
