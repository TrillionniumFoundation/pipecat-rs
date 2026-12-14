"""Independent hardware and exact rational rounding checks for integer HIA sqrt."""
import ctypes as C
from fractions import Fraction
import hashlib
import json
import math
import os
from pathlib import Path
import random
import struct
import subprocess
import sys
import unittest
from native import HIA_ROOT, load_module

def bits(x): return struct.unpack("<Q",struct.pack("<d",x))[0]
def number(x): return struct.unpack("<d",struct.pack("<Q",x))[0]
def canonical(x): return 0x7ff8000000000000 if x & 0x7fffffffffffffff > 0x7ff0000000000000 else x

class Float64SqrtNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib=load_module("numeric/float64_sqrt");cls.calls=0;cls.oracle=None
        path=os.environ.get("PIPECAT_SQRT_ORACLE")
        if path:
            artifact=Path(path);receipt=json.loads(artifact.with_suffix(".json").read_text())
            sha=lambda p:hashlib.sha256(p.read_bytes()).hexdigest()
            if (receipt.get("schema")!="pipecat.hia.sqrt-oracle.v1" or
                receipt["artifact_sha256"]!=sha(artifact) or
                receipt["source_sha256"]!=sha(Path(__file__).with_name("sqrt_oracle.rs"))):
                raise AssertionError("sqrt oracle receipt mismatch")
            cls.oracle=C.CDLL(str(artifact))
            cls.oracle.original_f64_sqrt.argtypes=[C.c_uint64]
            cls.oracle.original_f64_sqrt.restype=C.c_uint64
            cls.oracle.original_sqrt_control_bits.restype=C.c_uint32
            if cls.oracle.original_sqrt_control_bits():
                raise AssertionError("sqrt hardware reference requires nearest-even and no FTZ/DAZ")
    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(sqrt_hardware_comparisons=cls.calls,live_rust_oracle=bool(cls.oracle))))
    def check(self,raw):
        x=number(raw)
        expected=0x7ff8000000000000 if math.isnan(x) or x<0 else bits(math.sqrt(x))
        actual=self.lib.pc_f64_sqrt(raw)
        self.assertEqual(actual,expected,hex(raw))
        if self.oracle:self.assertEqual(actual,canonical(self.oracle.original_f64_sqrt(raw)),hex(raw))
        type(self).calls+=1
        return actual
    def test_known_answers_signed_zero_and_specials(self):
        fixed=[(0,0),(1<<63,1<<63),(0x3ff0000000000000,0x3ff0000000000000),
               (0x4000000000000000,0x3ff6a09e667f3bcd),(0x4010000000000000,0x4000000000000000),
               (1,0x1e60000000000000),(0x7ff0000000000000,0x7ff0000000000000),
               (0xfff0000000000000,0x7ff8000000000000)]
        for raw,expected in fixed:self.assertEqual(self.check(raw),expected)
        for raw in [0x7ff0000000000001,0x7ff8123456789abc,0xfff0000000000001,0xbff0000000000000]:
            self.assertEqual(self.check(raw),0x7ff8000000000000)
    def test_all_exponents_and_mantissa_boundaries(self):
        mantissas=[0,1,2,0x5555555555555,0xaaaaaaaaaaaaa,0xffffffffffffe,0xfffffffffffff]
        for exponent in range(2048):
            for mantissa in mantissas:
                raw=(exponent<<52)|mantissa
                self.check(raw);self.check(raw|(1<<63))
    def test_subnormal_ranges_and_seeded_arbitrary_bits(self):
        for raw in range(1,8193):
            self.check(raw);self.check(0x10000000000000-raw)
        rng=random.Random(0x53515254)
        for _ in range(32768):
            raw=rng.getrandbits(64)
            self.check(raw);self.check(raw&0x7fffffffffffffff)
    def test_exact_midpoint_cells(self):
        rng=random.Random(0x4d494450)
        inputs=[1,0xfffffffffffff,0x10000000000000,0x7fefffffffffffff]
        inputs += [rng.randrange(1,0x7ff0000000000000) for _ in range(512)]
        for raw in inputs:
            y=number(self.check(raw));x=Fraction.from_float(number(raw))
            middle=Fraction.from_float(y)
            lower=(Fraction.from_float(math.nextafter(y,0.0))+middle)/2
            upper=(Fraction.from_float(math.nextafter(y,math.inf))+middle)/2
            self.assertGreaterEqual(x,lower*lower)
            self.assertLessEqual(x,upper*upper)
            if x in (lower*lower,upper*upper):self.assertEqual(bits(y)&1,0)
    def test_values_near_rounded_square_midpoints(self):
        rng=random.Random(0x53515541)
        for _ in range(2048):
            y=number(rng.randrange(0x1e60000000000000,0x5fefffffffffffff))
            upper=math.nextafter(y,math.inf)
            midpoint=(Fraction.from_float(y)+Fraction.from_float(upper))/2
            square=midpoint*midpoint
            try:near=float(square)
            except OverflowError:continue
            if not math.isfinite(near) or near==0:continue
            for x in (math.nextafter(near,0.),near,math.nextafter(near,math.inf)):
                self.check(bits(x))
    def test_reproducible_source_and_direct_integer_receipt(self):
        subprocess.run([sys.executable,"-B",str(HIA_ROOT/"numeric/generate_float64_sqrt.py"),"--check"],
                       check=True,capture_output=True,text=True,timeout=60)
        self.assertEqual([x["module"] for x in self.lib.hia_receipt["inputs"]],
                         ["numeric/float64_ops","numeric/float64_sqrt"])
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertIs(claims["direct_machine_code"],True)
        for key in ["c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used","fallback_used"]:
            self.assertIs(claims[key],False)
if __name__=="__main__":unittest.main(verbosity=2)
