"""Materialize default serde_json Numbers in emitted HIA and compare exact bits."""
from __future__ import annotations
import argparse
import base64
import ctypes as C
import hashlib
import json
import math
import os
from pathlib import Path
import random
import struct
import sys
import unittest
from native import Buffer,load_module
import build_json_number_oracle as oracle_builder
from build_json_string_oracle import validate_profile
from test_json_value_native import reference as admission_reference,NUMBER,threshold

INVALID,CAPACITY,DEPTH,RANGE,TYPE=0x80000001,0x80000002,0x80000003,0x80000004,0x80000006
LIMIT=1<<20
MAX=(1<<64)-1
SIGN=1<<63
HERE=Path(__file__).resolve().parent
GOLDEN=HERE/"data"/"json_number_oracle.json"
REQUIRE_ORACLE=False

def digest(data):return hashlib.sha256(data).hexdigest()
def bits(value):return struct.unpack("<Q",struct.pack("<d",value))[0]
def unpack(data):return struct.unpack("<8Q",data[:64])

def reference(data,start=0,stop=None):
    stop=len(data) if stop is None else stop
    if start>stop or stop>len(data):return INVALID,None
    selected=data[start:stop]
    admitted=admission_reference(selected)
    if admitted>=0x80000000:return admitted,None
    token=selected.decode("utf-8").strip(" \t\r\n")
    match=NUMBER.fullmatch(token)
    if match is None:return TYPE,None
    integer,fraction,exp_sign,exp_digits=match.groups()
    negative=token.startswith("-")
    count=min(20,len(integer))
    while int(integer[:count])>MAX:count-=1
    magnitude=int(integer[:count]);exponent=len(integer)-count
    floating=fraction is not None or exp_digits is not None or count!=len(integer)
    if not floating and not negative:
        tag,stored=1,magnitude
        flags=3 if magnitude<SIGN else 1
        f=bits(float(magnitude))
        unsigned,signed=magnitude,magnitude if magnitude<SIGN else 0
    elif not floating and 0<magnitude<=SIGN:
        tag,stored=2,(-magnitude)&MAX
        flags=2;f=bits(float(-magnitude));unsigned,signed=0,stored
    else:
        if fraction is not None:
            for char in fraction:
                candidate=magnitude*10+int(char)
                if candidate>MAX:break
                magnitude=candidate;exponent-=1
        overflow=False
        if exp_digits is not None:
            text=exp_digits.lstrip("0") or "0"
            overflow=len(text)>10 or len(text)==10 and text>"2147483647"
            if not overflow:
                exponent+=(-1 if exp_sign=="-" else 1)*int(text)
                exponent=min(2147483647,max(-2147483648,exponent))
        value=0.0 if overflow else float(magnitude)
        if not overflow:
            while exponent < -308 and value!=0.0:
                value/=float(10**308);exponent+=308
            if value!=0.0 or -308<=exponent<=308:
                if exponent>=0:value*=float(10**exponent)
                else:value/=float(10**(-exponent))
        if negative:value=-value
        if not math.isfinite(value):return RANGE,None
        tag,stored,flags,f,unsigned,signed=3,bits(value),4,bits(value),0,0
    leading=len(selected)-len(selected.lstrip(b" \t\r\n"))
    return 0,(tag,stored,f,start+leading,len(token),flags,unsigned,signed)

def invoke_oracle(library,data,start=0,stop=None,capacity=64):
    stop=len(data) if stop is None else stop
    source=Buffer(data);output=Buffer(capacity,fill=0xa7)
    before=output.bytes()
    status=library.pc_serde_json_number(source.ptr,source.size,start,stop,output.ptr,output.size)
    source.assert_canaries();output.assert_canaries()
    if source.bytes()!=data:raise AssertionError("Rust modified source")
    if status and output.bytes()!=before:raise AssertionError("Rust modified failed output")
    return status,unpack(output.bytes()) if status==0 else None

def golden_cases():
    values=[b"0",b"-0",b"1",b"-1",b"1.0",b"-1.0",b"1e0",b"-0e0",
            b"1.7976931348623157e308",b"1.7976931348623158e308",
            b"2.2250738585072014e-308",b"2.2250738585072011e-308",
            b"2.4703282292062327e-324",b"2.4703282292062328e-324",
            b"-434090309.0e-49",b"-473874573081356.5632e30"]
    for exponent in range(-650,310):
        values.extend((f"1e{exponent}".encode(),f"-3E{exponent:+d}".encode()))
    for power in range(65):
        for delta in (-3,-2,-1,0,1,2,3):
            value=(1<<power)+delta
            if value>=0:values.extend((str(value).encode(),("-"+str(value)).encode()))
    for exponent in range(289,309):
        limit=threshold(exponent)
        for delta in (-2,-1,0,1,2):
            value=max(0,min(MAX,limit+delta))
            values.extend((f"{value}e{exponent}".encode(),f"-{value}e{exponent}".encode()))
    for prefix in ("1844674407370955161","18446744073709551619",
                   "18446744073709551615","18446744073709551616","9007199254740993"):
        for fraction in ("0","1","5","9","00000000000000000000001","98765432109876543210987"):
            for exponent in (-330,-19,0,280):
                values.append(f"{prefix}.{fraction}e{exponent}".encode())
    for prefix in ("0","-0","1","-1","0.000000000000000000000001","1000000000000000000000"):
        for exponent in ("2147483646","2147483647","2147483648","2147483649",
                         "9999999999999999999999","0000000000308"):
            for sign in ("+","-"):values.append((prefix+"e"+sign+exponent).encode())
    rng=random.Random(0x151f64)
    for _ in range(512):
        digits=str(rng.randrange(1,10))+"".join(rng.choice("0123456789") for _ in range(rng.randrange(150)))
        cut=rng.randrange(1,len(digits)+1)
        value=rng.choice(("","-"))+digits[:cut]+"."+(digits[cut:] or "0")
        value+="e"+str(rng.randrange(-700,330))
        values.append(value.encode())
    values.extend([b"",b" ",b"+1",b"01",b"-01",b"-",b".1",b"1.",b"1e",b"1e+",
                   b"1e-",b"1x",b"1 2",b"1\x00",b"NaN",b"Infinity",b"-Infinity",
                   b"1,0",b"0xff",b"1_0",b"1.2.3",b"\xef\xbb\xbf1",b"\xff1",
                   b"null",b"true",b"false",b"[]",b"{}",b'"1"',b"[1,2]",
                   b'{"n":1e9999}',b'"\\ud800"',b"["*127+b"0"+b"]"*127,
                   b"["*128+b"0"+b"]"*128])
    rows=[(data,0,len(data)) for data in values]
    for data in values[:40]+values[-15:]:
        wrapped=b"\xffouter\x00 \n"+data+b" \t\x00tail\xff"
        rows.append((wrapped,8,len(wrapped)-6))
    return list(dict.fromkeys(rows))

def write_golden(library,path):
    rows=[]
    for data,start,stop in golden_cases():
        status,metadata=invoke_oracle(library,data,start,stop)
        rows.append([base64.b64encode(data).decode(),start,stop,status,
                     None if metadata is None else [f"{value:016x}" for value in metadata]])
    record=dict(schema="pipecat.hia.json-number-golden.v1",oracle=library.receipt,
                hardware_control_bits=library.pc_serde_json_number_mxcsr()&(0x6000|0x8000|0x40),
                row_count=len(rows),rows_sha256=digest(json.dumps(rows,separators=(",",":")).encode()),
                rows=rows)
    Path(path).write_text(json.dumps(record,indent=2,sort_keys=True)+"\n")
    print(json.dumps(dict(golden=str(path),records=len(rows),rows_sha256=record["rows_sha256"])))

class JsonNumberNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("protocol/json_number")
        path=os.environ.get("PIPECAT_JSON_NUMBER_ORACLE")
        if REQUIRE_ORACLE and not path:raise RuntimeError("--require-oracle needs --oracle or PIPECAT_JSON_NUMBER_ORACLE")
        cls.oracle=oracle_builder.load(path) if path else None
        cls.calls=cls.live=cls.golden=cls.guards=0
        one=struct.unpack("<d",struct.pack("<Q",0x3ff0000000000000))[0]
        half_ulp=struct.unpack("<d",struct.pack("<Q",0x3ca0000000000000))[0]
        minimum=struct.unpack("<d",struct.pack("<Q",1))[0]
        if bits(one+half_ulp)!=0x3ff0000000000000 or bits(minimum+minimum)!=2:
            raise RuntimeError("reference hardware requires nearest-even and subnormal support")

    @classmethod
    def tearDownClass(cls):
        receipt=cls.lib.hia_receipt
        report=dict(schema="pipecat.hia.json-number-execution.v1",
                    native_calls=cls.calls,live_original_calls=cls.live,
                    committed_original_cases=cls.golden,abi_refusals=cls.guards,
                    source_sha256=receipt["source_sha256"],inputs=receipt["inputs"],
                    compiler=receipt["compiler"],
                    artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"],
                    default_std_profile=True,float_roundtrip=False,arbitrary_precision=False,
                    hosted_numeric_callbacks=False,whole_value_materialization=False)
        path=os.environ.get("PIPECAT_JSON_NUMBER_REPORT")
        if path:Path(path).write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
        print("JSON Number controls: "+json.dumps({k:report[k] for k in
              ("native_calls","live_original_calls","committed_original_cases","abi_refusals")},sort_keys=True))

    def check(self,data,start=0,stop=None,*,capacity=80,whole=False,expected=None):
        stop=len(data) if stop is None else stop
        wanted=reference(data,start,stop) if expected is None else expected
        if wanted[0]==0 and capacity<64:wanted=(CAPACITY,None)
        source=Buffer(data);output=Buffer(capacity,fill=0xa3)
        before=output.bytes()
        if whole:
            self.assertEqual((start,stop),(0,len(data)))
            status=self.lib.pc_json_number_parse(source.ptr,source.size,output.ptr,output.size)
        else:
            status=self.lib.pc_json_number_parse_range(source.ptr,source.size,start,stop,
                                                       output.ptr,output.size)
        type(self).calls+=1
        source.assert_canaries();output.assert_canaries()
        self.assertEqual(source.bytes(),data)
        actual=(status,unpack(output.bytes()) if status==0 else None)
        self.assertEqual(actual,wanted,(data[:100],len(data),start,stop,actual,wanted))
        if status:self.assertEqual(output.bytes(),before)
        else:self.assertEqual(output.bytes()[64:],before[64:])
        if self.oracle is not None:
            original=invoke_oracle(self.oracle,data,start,stop,capacity)
            type(self).live+=1
            self.assertEqual(actual,original,("actual serde_json",data[:100],start,stop,actual,original))
        return actual

    def test_01_mandatory_original_corpus(self):
        record=json.loads(GOLDEN.read_text())
        self.assertEqual(record["schema"],"pipecat.hia.json-number-golden.v1")
        validate_profile(record["oracle"]["serde_profile"])
        self.assertEqual(record["oracle"]["bridge_sha256"],oracle_builder.digest(oracle_builder.SOURCE))
        self.assertEqual(record["oracle"]["builder_sha256"],oracle_builder.digest(oracle_builder.__file__))
        self.assertTrue(record["oracle"]["test_only"])
        self.assertEqual(record["hardware_control_bits"],0)
        rows=record["rows"];inputs=golden_cases()
        self.assertEqual(record["row_count"],len(rows))
        self.assertEqual(len(rows),len(inputs))
        self.assertEqual(record["rows_sha256"],digest(json.dumps(rows,separators=(",",":")).encode()))
        for row,(data,start,stop) in zip(rows,inputs,strict=True):
            self.assertEqual(row[:3],[base64.b64encode(data).decode(),start,stop])
            expected=(row[3],None if row[4] is None else tuple(int(word,16) for word in row[4]))
            self.assertEqual(reference(data,start,stop),expected,(data[:100],start,stop))
            self.check(data,start,stop,expected=expected)
        type(self).golden=len(rows)

    def test_02_stored_representation_and_integer_access(self):
        cases=[(b"0",1,0,3,0,0),(b"-0",3,SIGN,4,0,0),
               (b"1",1,1,3,1,1),(b"-1",2,MAX,2,0,MAX),
               (b"1.0",3,0x3ff0000000000000,4,0,0),
               (b"1e0",3,0x3ff0000000000000,4,0,0),
               (b"-0e999999999999999999999999",3,SIGN,4,0,0),
               (str(SIGN-1).encode(),1,SIGN-1,3,SIGN-1,SIGN-1),
               (str(SIGN).encode(),1,SIGN,1,SIGN,0),
               (str(MAX).encode(),1,MAX,1,MAX,0),
               (("-"+str(SIGN)).encode(),2,SIGN,2,0,SIGN),
               (str(MAX+1).encode(),3,0x43f0000000000000,4,0,0),
               (("-"+str(SIGN+1)).encode(),3,0xc3e0000000000000,4,0,0)]
        for data,tag,stored,flags,unsigned,signed in cases:
            expected_float=stored if tag==3 else bits(float(stored if tag==1 else stored-(1<<64)))
            expected=(0,(tag,stored,expected_float,0,len(data),flags,unsigned,signed))
            self.check(data,whole=True,expected=expected)
            self.check(data,expected=expected)

    def test_03_pow10_and_default_rounding_distinctions(self):
        for power in range(309):
            data=f"1e{power}".encode()
            expected=bits(float(10**power))
            self.check(data,expected=(0,(3,expected,expected,0,len(data),4,0,0)))
        for raw in (b"-434090309.0e-49",b"-473874573081356.5632e30"):
            status,metadata=self.check(raw)
            self.assertEqual(status,0)
            self.assertNotEqual(metadata[2],bits(float(raw)))
            self.assertEqual(abs(metadata[2]-bits(float(raw))),1)
        raw=b"1.7976931348623158e308"
        self.assertTrue(math.isfinite(float(raw)))
        self.check(raw,expected=(RANGE,None))

    def test_04_integer_boundaries_and_random_values(self):
        rng=random.Random(0x151164)
        for _ in range(12000):
            value=rng.getrandbits(64)
            self.check(str(value).encode())
            self.check(("-"+str(value)).encode())
        for power in range(1,128):
            for delta in (-4,-3,-2,-1,0,1,2,3,4):
                value=(1<<power)+delta
                if value<0:continue
                for sign in ("","-"):
                    self.check((sign+str(value)).encode())

    def test_05_seeded_long_significands_and_protocol_spans(self):
        rng=random.Random(0x151dec)
        for index in range(20000):
            count=rng.randrange(1,220)
            digits=str(rng.randrange(1,10))+"".join(rng.choice("0123456789") for _ in range(count-1))
            cut=rng.randrange(1,len(digits)+1)
            value=rng.choice(("","-"))+digits[:cut]
            if index%3:value+="."+(digits[cut:] or "0")
            if index%5:value+="e"+str(rng.randrange(-750,330))
            data=value.encode()
            if index%7==0:
                prefix=b'{"data":{"sample_rate":'
                complete=prefix+data+b',"channels":2}}'
                self.check(complete,len(prefix),len(prefix)+len(data))
            elif index%7==1:
                complete=b"\xffprefix \r\n"+data+b"\t \xffsuffix"
                self.check(complete,7,len(complete)-7)
            else:self.check(data,whole=index%7==2)
        payload=b'{"offset":-434090309.0e-49,"gain":1.0,"sample_rate":48000}'
        for raw in (b"-434090309.0e-49",b"1.0",b"48000"):
            position=payload.index(raw)
            self.check(payload,position,position+len(raw))
        self.check(payload,expected=(TYPE,None))

    def test_06_underflow_exponent_and_fraction_restart(self):
        significands=(1,2,3,5,9,10,(1<<53)-1,1<<53,(1<<53)+1,MAX)
        for exponent in range(-660,-280):
            for value in significands:
                for sign in ("","-"):
                    self.check(f"{sign}{value}e{exponent}".encode())
        for integer in ("18446744073709551619","18446744073709551615","18446744073709551616"):
            for fraction in ("0","1","5","6","9","123456789012345678901234567890"):
                for power in ("0","-19","-308","-326","289"):
                    self.check(f"{integer}.{fraction}e{power}".encode())
        for coefficient in ("0","-0","1","-1","0."+"0"*2048+"1","1"+"0"*2048):
            for magnitude in ("2147483646","2147483647","2147483648","2147483649",
                              "0000002147483648","9"*100):
                for sign in ("+","-"):
                    self.check(f"{coefficient}e{sign}{magnitude}".encode())

    def test_07_bounds_capacity_and_failure_atomicity(self):
        valid=b" \t-434090309.0e-49\r\n"
        for capacity in range(64):
            self.check(valid,capacity=capacity,expected=(CAPACITY,None))
        self.check(valid,capacity=64)
        self.check(valid,capacity=129)
        bad=[b"",b"\t",b"1e",b"1e+",b"1e-",b"1.",b"-",b"+1",b"01",b"-01",
             b"1 2",b"1x",b"1\x00",b"1\xff",b"1.25 false",b"1.25 }",
             b'"\\udfff"',b"0x10",b"NaN",b"Infinity"]
        for data in bad:
            for capacity in (0,63,64,97):
                self.check(data,capacity=capacity,expected=(INVALID,None))
        for data in (b"null",b"true",b'"123"',b"{}",b"[]"):
            self.check(data,capacity=0,expected=(TYPE,None))
        self.check(b'{"x":1e9999}',capacity=0,expected=(RANGE,None))
        for depth,expected in ((127,TYPE),(128,DEPTH)):
            self.check(b"["*depth+b"0"+b"]"*depth,expected=(expected,None))
        for start,stop in ((2,1),(0,2),(MAX,MAX),(MAX,0),(0,MAX)):
            self.check(b"1",start,stop,expected=(INVALID,None))
        self.check(b"x12x",1,3)
        self.check(b"0."+b"0"*(LIMIT-2),whole=True)
        self.check(b"-0."+b"0"*(LIMIT-3),whole=True)
        self.check(b"1"+b"0"*(LIMIT-1),whole=True,expected=(RANGE,None))
        self.check(b"0." + b"0"*(LIMIT-4)+b"1x",whole=True,expected=(INVALID,None))
        self.check(b" "*(LIMIT-2)+b"-0",whole=True)

    def test_08_foreign_buffer_guards(self):
        source=Buffer(b"1"+b" "*95);target=Buffer(96,fill=0xc1)
        before=source.bytes(),target.bytes()
        pointer=int(source.ptr.value)
        cases=[(source.ptr,LIMIT+1,0,1,target.ptr,target.size,1),
               (None,1,0,1,target.ptr,target.size,2),
               (C.c_void_p(MAX-3),8,0,1,target.ptr,target.size,3),
               (source.ptr,source.size,0,1,None,64,2),
               (source.ptr,source.size,0,1,target.ptr,LIMIT+1,1),
               (source.ptr,source.size,0,1,C.c_void_p(MAX-3),8,3),
               (source.ptr,source.size,0,1,source.ptr,64,4),
               (source.ptr,source.size,0,1,C.c_void_p(pointer+8),64,4)]
        for src,length,start,stop,out,capacity,abi in cases:
            result=self.lib.pc_json_number_parse_range(src,length,start,stop,out,capacity)
            type(self).guards+=1
            self.assertEqual(result,abi<<32)
            self.assertEqual((source.bytes(),target.bytes()),before)
            source.assert_canaries();target.assert_canaries()
        result=self.lib.pc_json_number_parse_range(source.ptr,source.size,0,1,None,0)
        self.assertEqual(result,CAPACITY)
        result=self.lib.pc_json_number_parse_range(None,0,0,0,target.ptr,target.size)
        self.assertEqual(result,INVALID)
        type(self).guards+=2
        self.assertEqual((source.bytes(),target.bytes()),before)

    def test_09_direct_integer_hia_and_frozen_dependencies(self):
        receipt=self.lib.hia_receipt
        artifact=receipt["artifacts"]["shared"]
        self.assertTrue(artifact["claims"]["direct_machine_code"])
        for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used",
                    "llvm_ir_used","assembler_used"):
            self.assertFalse(artifact["claims"][key])
        self.assertEqual(artifact["binary_inventory"]["unresolved_imports"],["abort"])
        inputs={item["module"]:item for item in receipt["inputs"]}
        self.assertIn("protocol/json_value",inputs)
        self.assertEqual(inputs["numeric/float64_ops"]["source_sha256"],
                         "e54a34314c240ddc3eb0bd95a0064bbe57d550c752d802d2706e2affaa78fde6")
        self.assertEqual(receipt["signatures"]["pc_json_number_parse_range"],
                         dict(params=["readbuf","usize","usize","mutbuf"],
                              returns=["u32"],borrowed=True))

def main():
    global REQUIRE_ORACLE
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--oracle")
    parser.add_argument("--require-oracle",action="store_true")
    parser.add_argument("--report")
    parser.add_argument("--write-golden",type=Path)
    args,remaining=parser.parse_known_args()
    if args.oracle:os.environ["PIPECAT_JSON_NUMBER_ORACLE"]=args.oracle
    if args.report:os.environ["PIPECAT_JSON_NUMBER_REPORT"]=args.report
    REQUIRE_ORACLE=args.require_oracle
    if args.write_golden:
        path=os.environ.get("PIPECAT_JSON_NUMBER_ORACLE")
        if not path:parser.error("--write-golden requires an actual --oracle")
        write_golden(oracle_builder.load(path),args.write_golden)
        return 0
    result=unittest.main(argv=[sys.argv[0],*remaining],exit=False)
    return 0 if result.result.wasSuccessful() and not result.result.skipped else 1

if __name__=="__main__":
    raise SystemExit(main())

