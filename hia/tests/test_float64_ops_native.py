"""Integer HIA binary64 operations against Rust controls and host scalar arithmetic."""
from __future__ import annotations
import argparse
from fractions import Fraction
import hashlib
import json
import math
import operator
import os
from pathlib import Path
import random
import struct
import sys
import unittest
from native import load_module
import build_float64_ops_oracle as oracle_builder

MASK=(1<<64)-1
SIGN=1<<63
INF=0x7ff0000000000000
QNAN=0x7ff8000000000000
FRAC=(1<<52)-1
ARITH=oracle_builder.ARITHMETIC
REQUIRE_ORACLE=False
OPS=dict(add=operator.add,sub=operator.sub,mul=operator.mul,div=operator.truediv)

def decode(value):
    return struct.unpack("<d",struct.pack("<Q",value))[0]

def encode(value):
    return struct.unpack("<Q",struct.pack("<d",value))[0]

def canonical(value):
    return oracle_builder.canonical(value)

def hardware(name,a,b=None):
    if name in ARITH:
        try:return canonical(encode(OPS[name](decode(a),decode(b))))
        except ZeroDivisionError:
            if a & (SIGN-1)==0 or canonical(a)==QNAN:return QNAN
            return ((a^b)&SIGN)|INF
    if name=="from_u64":return encode(float(a))
    if name=="from_i64":return encode(float(a if a<SIGN else a-(1<<64)))
    value=decode(a)
    if name=="to_u64":
        return 0 if math.isnan(value) or value<=0 else MASK if value>=MASK else int(value)
    if name=="to_i64":
        result=0 if math.isnan(value) else -SIGN if value<=-SIGN else SIGN-1 if value>=SIGN-1 else int(value)
        return result&MASK
    if name=="is_finite":return int(math.isfinite(value))
    other=decode(b)
    if math.isnan(value) or math.isnan(other):return 3
    return 0 if value<other else 2 if value>other else 1

def exact_value(bits):
    e=(bits>>52)&2047
    coefficient=(bits&FRAC)|((1<<52) if e else 0)
    power=e-1075 if e else -1074
    value=Fraction(coefficient*(1<<power),1) if power>=0 else Fraction(coefficient,1<<-power)
    return -value if bits&SIGN else value

def exact_result(name,a,b):
    value=OPS[name](exact_value(a),exact_value(b))
    if value==0:return hardware(name,a,b)
    try:return encode(float(value))
    except OverflowError:return INF|(SIGN if value<0 else 0)

class Float64NativeTests(unittest.TestCase):
    counts={}
    live_calls=0
    golden_count=0

    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("numeric/float64_ops")
        cls.counts={};cls.live_calls=0;cls.golden_count=0
        selected=os.environ.get("PIPECAT_FLOAT64_ORACLE")
        if REQUIRE_ORACLE and not selected:
            raise RuntimeError("--require-oracle needs PIPECAT_FLOAT64_ORACLE")
        cls.oracle=oracle_builder.load(selected) if selected else None
        one=decode(0x3ff0000000000000);half_ulp=decode(0x3ca0000000000000)
        odd=decode(0x3ff0000000000001)
        probes=[(encode(one+half_ulp),0x3ff0000000000000),
                (encode(odd+half_ulp),0x3ff0000000000002),
                (encode(-one-half_ulp),0xbff0000000000000),
                (encode(decode(1)+decode(1)),2),
                (encode(decode(0x0010000000000000)*decode(0x3fe0000000000000)),
                 0x0008000000000000)]
        if any(actual!=expected for actual,expected in probes):
            raise RuntimeError("host control needs nearest-even and gradual underflow")

    @classmethod
    def tearDownClass(cls):
        receipt=cls.lib.hia_receipt
        report=dict(schema="pipecat.hia.float64-ops-execution.v1",
                    native_calls=cls.counts,total_native_calls=sum(cls.counts.values()),
                    live_rust_calls=cls.live_calls,live_rust_oracle=cls.oracle is not None,
                    golden_rows=cls.golden_count,
                    nan_policy="positive quiet 0x7ff8000000000000 for arithmetic",
                    source_sha256=receipt["source_sha256"],
                    artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"],
                    compiler=receipt["compiler"],hosted_math_in_production=False,
                    complete_float_library=False)
        output=os.environ.get("PIPECAT_FLOAT64_REPORT")
        if output:Path(output).write_text(json.dumps(report,indent=2,sort_keys=True)+"\n")
        print("float64 controls: "+json.dumps({k:report[k] for k in
            ("total_native_calls","live_rust_calls","golden_rows")},sort_keys=True))

    def check(self,name,a,b=None,expected=None):
        if expected is None:expected=hardware(name,a,b)
        args=[a] if b is None else [a,b]
        actual=getattr(self.lib,"pc_f64_"+name)(*args)&MASK
        cls=type(self);cls.counts[name]=cls.counts.get(name,0)+1
        self.assertEqual(actual,expected,(name,f"{a:016x}",None if b is None else f"{b:016x}",
                                         f"actual={actual:016x}",f"expected={expected:016x}"))
        if self.oracle is not None:
            raw=getattr(self.oracle,"oracle_"+name)(*args)&MASK
            control=canonical(raw) if name in ARITH else raw
            cls.live_calls+=1
            self.assertEqual(actual,control,("Rust",name,f"{a:016x}",b))
        return actual

    def test_01_pinned_actual_rust_controls(self):
        path=Path(__file__).with_name("data")/"float64_ops_oracle.json"
        record=json.loads(path.read_text())
        self.assertEqual(record["schema"],"pipecat.float64.hardware-golden.v1")
        source_hash=hashlib.sha256(oracle_builder.SOURCE.read_bytes()).hexdigest()
        builder_hash=hashlib.sha256(Path(oracle_builder.__file__).read_bytes()).hexdigest()
        self.assertEqual(record["source_sha256"],source_hash)
        self.assertEqual(record["builder_sha256"],builder_hash)
        self.assertEqual(record["rust_release"],oracle_builder.RUST_RELEASE)
        self.assertEqual(record["hardware_control_bits"],0)
        self.assertEqual(record["oracle"]["source_sha256"],source_hash)
        self.assertEqual(record["oracle"]["builder_sha256"],builder_hash)
        self.assertEqual(record["oracle"]["rust_release"],oracle_builder.RUST_RELEASE)
        self.assertIn("release: "+oracle_builder.RUST_RELEASE+"\n",
                      record["oracle"]["rustc_verbose_version"])
        self.assertFalse(record["oracle"]["production_dependency"])
        rows=record["rows"];inputs=list(oracle_builder.cases())
        self.assertEqual(record["row_count"],len(rows))
        self.assertEqual(len(rows),len(inputs))
        self.assertEqual(record["rows_sha256"],
            hashlib.sha256(json.dumps(rows,separators=(",",":")).encode()).hexdigest())
        for row,(name,a,b) in zip(rows,inputs,strict=True):
            self.assertEqual(row[:3],[name,f"{a:016x}",None if b is None else f"{b:016x}"])
            raw,expected=int(row[3],16),int(row[4],16)
            self.assertEqual(expected,canonical(raw) if name in ARITH else raw)
            self.check(name,a,b,expected=expected)
        type(self).golden_count=len(rows)

    def test_02_special_values_and_signed_zero(self):
        zero,negative_zero,one,negative_one=0,SIGN,0x3ff0000000000000,0xbff0000000000000
        cases=[("add",zero,negative_zero,zero),("add",negative_zero,negative_zero,negative_zero),
               ("sub",zero,zero,zero),("sub",negative_zero,zero,negative_zero),
               ("sub",negative_zero,negative_zero,zero),("add",one,negative_one,zero),
               ("sub",one,one,zero),("mul",zero,negative_one,negative_zero),
               ("mul",negative_zero,negative_one,zero),("div",zero,negative_one,negative_zero),
               ("div",negative_one,INF,negative_zero),("div",one,zero,INF),
               ("div",one,negative_zero,INF|SIGN),("mul",INF,zero,QNAN),
               ("div",zero,zero,QNAN),("div",INF,INF,QNAN),("add",INF,INF|SIGN,QNAN)]
        for name,a,b,expected in cases:self.check(name,a,b,expected)
        for a in (INF+1,QNAN,INF+FRAC,SIGN|INF|1,SIGN|QNAN):
            for b in oracle_builder.edges():
                for name in ARITH:
                    self.check(name,a,b,QNAN);self.check(name,b,a,QNAN)
                self.check("compare",a,b,3)
                self.check("compare",b,a,3)
            self.check("is_finite",a,expected=0)
            self.check("to_i64",a,expected=0);self.check("to_u64",a,expected=0)
        self.check("compare",zero,negative_zero,1)
        self.check("compare",negative_zero,zero,1)

    def test_03_all_exponent_boundaries(self):
        half,two,next_one=0x3fe0000000000000,0x4000000000000000,0x3ff0000000000001
        for exponent in range(2047):
            for fraction in (0,1,FRAC):
                for sign in (0,SIGN):
                    value=sign|(exponent<<52)|fraction
                    for scale in (half,two,next_one):
                        self.check("mul",value,scale);self.check("div",value,scale)
                    neighbor=(value & SIGN)|max(0,(value & (SIGN-1))-1)
                    self.check("add",value,neighbor^SIGN)
                    self.check("sub",value,neighbor)

    def test_04_seeded_finite_arithmetic(self):
        rng=random.Random(0xf640ba51)
        def finite():
            value=rng.getrandbits(64)
            while value & INF == INF:value=rng.getrandbits(64)
            return value
        for _ in range(100000):
            a,b=finite(),finite()
            for name in ARITH:self.check(name,a,b)
            self.check("compare",a,b)

    def test_05_integer_casts_and_saturation(self):
        values={0,MASK,SIGN,SIGN-1}
        for bit in range(64):
            for delta in (-3,-2,-1,0,1,2,3):
                candidate=(1<<bit)+delta
                if 0<=candidate<=MASK:values.add(candidate)
        rng=random.Random(0xf641ca57)
        values.update(rng.getrandbits(64) for _ in range(65536))
        for value in sorted(values):
            for name in ("from_u64","from_i64","to_u64","to_i64","is_finite"):
                self.check(name,value)
        for threshold in (0x3ff0000000000000,0x4330000000000000,
                          0x4340000000000000,0x43e0000000000000,0x43f0000000000000):
            for delta in range(-8,9):
                for sign in (0,SIGN):
                    for name in ("to_u64","to_i64"):
                        self.check(name,(threshold+delta)|sign)
        for value in range((1<<53)-16,(1<<53)+17):
            self.check("from_u64",value)
            self.check("from_i64",(-value)&MASK)

    def test_06_alignment_cancellation_and_rounding(self):
        exponents=(1,2,52,53,1022,1023,1024,2045,2046)
        gaps=tuple(range(66))+(127,511,1023,2045)
        for exponent in exponents:
            for fraction in (0,1,2,3,FRAC-1,FRAC):
                a=(exponent<<52)|fraction
                for gap in gaps:
                    lower=max(0,exponent-gap)
                    b=(lower<<52)|(FRAC if gap&1 else 1)
                    for sign in (0,SIGN):
                        self.check("add",a|sign,b)
                        self.check("sub",a|sign,b)
        # Exact ties at both parities, across the normal/subnormal boundary and zero.
        for a,b in ((0x3ff0000000000000,0x3ca0000000000000),
                    (0x3ff0000000000001,0x3ca0000000000000),
                    (0x3fffffffffffffff,0x3cb0000000000000),
                    (0x7fefffffffffffff,0x7c90000000000000),
                    (0x0010000000000000,0x3fefffffffffffff),
                    (1,0x3fe0000000000000),(3,0x3fe0000000000000),
                    (0x0010000000000001,0x3fe0000000000000)):
            for name in ARITH:
                self.check(name,a,b);self.check(name,a|SIGN,b)

    def test_07_exact_rational_rounding_controls(self):
        rng=random.Random(0xf64eac7)
        pairs=[]
        finite=[value for value in oracle_builder.edges() if value & INF != INF]
        for a in finite:
            for b in finite:
                if b & (SIGN-1):pairs.append((a,b))
        for _ in range(1024):
            a,b=rng.getrandbits(64),rng.getrandbits(64)
            a=(a & ~INF)|((rng.randrange(2047))<<52)
            b=(b & ~INF)|((rng.randrange(2047))<<52)
            if b & (SIGN-1)==0:b=1
            pairs.append((a,b))
        for a,b in pairs:
            for name in ARITH:
                expected=exact_result(name,a,b)
                self.assertEqual(expected,hardware(name,a,b),("host/exact",name,a,b))
                self.check(name,a,b,expected)

    def test_08_direct_hia_artifact_and_scalar_abi(self):
        receipt=self.lib.hia_receipt
        shared=receipt["artifacts"]["shared"]
        self.assertTrue(shared["claims"]["direct_machine_code"])
        for flag in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used",
                     "llvm_ir_used","assembler_used"):
            self.assertFalse(shared["claims"][flag])
        self.assertEqual(shared["binary_inventory"]["unresolved_imports"],["abort"])
        self.assertEqual(receipt["borrowed_exports"],[])
        self.assertEqual(receipt["module"],"numeric/float64_ops")
        for name in ARITH:
            self.assertEqual(receipt["signatures"]["pc_f64_"+name],
                             dict(params=["u64","u64"],returns=["u64"],borrowed=False))
        self.assertEqual(receipt["signatures"]["pc_f64_from_i64"]["params"],["i64"])
        self.assertEqual(receipt["signatures"]["pc_f64_to_i64"]["returns"],["i64"])
        self.assertEqual(receipt["signatures"]["pc_f64_compare"]["returns"],["u32"])
        self.assertEqual(receipt["signatures"]["pc_f64_is_finite"]["returns"],["u32"])


def main():
    global REQUIRE_ORACLE
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-oracle",action="store_true")
    args,remaining=parser.parse_known_args()
    REQUIRE_ORACLE=args.require_oracle
    result=unittest.main(argv=[sys.argv[0],*remaining],exit=False)
    return 0 if result.result.wasSuccessful() and not result.result.skipped else 1

if __name__=="__main__":
    raise SystemExit(main())

