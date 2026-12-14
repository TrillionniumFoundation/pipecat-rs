"""Execute decimal parsing and AudioHook positions through direct HIA machine code."""
from __future__ import annotations
import json, math, os, random, sys, time, unittest
from pathlib import Path
from fractions import Fraction
from native import Buffer, load_module
from decimal64_cases import E, Original, as_bits, as_float, decimal_cases, exact_decimal, format_cases, golden, digest

COUNTS = {"native_parse": 0, "native_position": 0, "native_format": 0, "native_length": 0}
ORACLE = None
REQUIRE = "--require-oracle" in sys.argv
if REQUIRE:
    sys.argv.remove("--require-oracle")
if os.environ.get("PIPECAT_DECIMAL64_ORACLE"):
    ORACLE = Original(os.environ["PIPECAT_DECIMAL64_ORACLE"])
elif REQUIRE:
    raise RuntimeError("--require-oracle needs PIPECAT_DECIMAL64_ORACLE")

class NumericPositions(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.decimal = load_module("numeric/decimal64")
        cls.position = load_module("protocol/audiohook_position")
        cls.controls, cls.manifest = golden()

    def decode(self, result):
        self.assertEqual(result >> 32, 0, "foreign ABI refusal")
        return result & 0xffffffff

    def parse(self, source, *, position=False, start=0, count=None):
        inp = Buffer(source)
        work = Buffer(2128, fill=0xac)
        out = Buffer(24, fill=0xcc)
        if position:
            temporary = Buffer(24, fill=0x93)
            result = self.decode(self.position.pc_audiohook_position_parse(
                inp.ptr, inp.size, work.ptr, work.size, temporary.ptr, temporary.size, out.ptr, out.size))
            temporary.assert_canaries()
            self.assertEqual(temporary.bytes()[8:], b"\x93"*16)
            COUNTS["native_position"] += 1
        else:
            count = len(source) - start if count is None else count
            result = self.decode(self.decimal.pc_decimal64_parse(
                inp.ptr, inp.size, start, count, work.ptr, work.size, out.ptr, out.size))
            COUNTS["native_parse"] += 1
        for buffer in (inp, work, out):
            buffer.assert_canaries()
        self.assertEqual(inp.bytes(), source)
        self.assertEqual(work.bytes()[2112:], b"\xac"*16)
        self.assertEqual(out.bytes()[8:], b"\xcc"*16)
        if result:
            self.assertEqual(out.bytes(), b"\xcc"*24)
            observed = (result, None)
        else:
            observed = (0, int.from_bytes(out.bytes()[:8], "little"))
        if ORACLE and (position or start <= len(source) and count <= len(source)-start):
            selected = source if position else source[start:start+count]
            self.assertEqual(observed, ORACLE.parse(selected, position), selected[:90])
        return observed

    def format(self, bits, capacity=320):
        work, out = Buffer(2128, fill=0xac), Buffer(capacity, fill=0xcc)
        length = self.decode(self.position.pc_audiohook_position_format_len(bits, work.ptr, work.size))
        COUNTS["native_length"] += 1
        result = self.decode(self.position.pc_audiohook_position_format(bits, work.ptr, work.size, out.ptr, out.size))
        COUNTS["native_format"] += 1
        for buf in (work, out):
            buf.assert_canaries()
        self.assertEqual(work.bytes()[2112:], b"\xac"*16)
        if result >= E:
            self.assertEqual(out.bytes(), b"\xcc"*capacity)
            observed = (result, None)
            if result != E+2:
                self.assertEqual(length, result)
        else:
            self.assertEqual(result, length)
            self.assertEqual(out.bytes()[result:], b"\xcc"*(capacity-result))
            observed = (result, out.bytes()[:result].decode("ascii"))
        if ORACLE:
            self.assertEqual(observed, ORACLE.format(bits, capacity), hex(bits))
        return observed

    def test_01_actual_original_decimal_controls(self):
        cases = list(decimal_cases())
        self.assertEqual(len(cases), self.manifest["decimal_cases"])
        for source, row in zip(cases, self.controls["decimal"]):
            self.assertEqual(digest(source), row[0])
            self.assertEqual(self.parse(source), tuple(row[1:3]), source[:100])

    def test_02_original_position_controls(self):
        for source, row in zip(decimal_cases(), self.controls["decimal"]):
            self.assertEqual(self.parse(b"PT"+source+b"S", position=True), tuple(row[3:5]), source[:100])

    def test_03_original_format_controls(self):
        cases = list(format_cases())
        self.assertEqual(len(cases), self.manifest["format_cases"])
        for bits, row in zip(cases, self.controls["format"]):
            self.assertEqual(bits, row[0])
            self.assertEqual(self.format(bits), tuple(row[1:]))

    def test_04_every_finite_exponent_and_sign(self):
        rng = random.Random(51641)
        for exp in range(2047):
            for sign in (0, 1):
                bits = (sign << 63) | (exp << 52) | rng.getrandbits(52)
                self.assertEqual(self.parse(repr(as_float(bits)).encode()), (0, bits))

    def test_05_exact_rational_midpoints(self):
        for bits in (0, 1, 2, 3, 0xfffffffffffff, 0x10000000000000,
                     0x3fefffffffffffff, 0x3ff0000000000000, 0x3ff0000000000001):
            value = (Fraction(as_float(bits))+Fraction(as_float(bits+1)))/2
            selected = bits if bits % 2 == 0 else bits+1
            text = exact_decimal(value).encode()
            self.assertEqual(self.parse(text), (0, selected))
            self.assertEqual(self.parse(b"-"+text), (0, selected | (1<<63)))

    def test_06_source_intervals_and_reuse(self):
        for text, bits in ((b"0.1", as_bits(0.1)), (b"-0", 1<<63),
                           (b"5e-324", 1), (b"1.7976931348623157e308", 0x7fefffffffffffff)):
            self.assertEqual(self.parse(b"prefix:"+text+b":suffix", start=7, count=len(text)), (0, bits))
        for start, count in ((4,0), (2,2), ((1<<64)-1,0), (1,(1<<64)-1)):
            self.assertEqual(self.parse(b"1.0", start=start, count=count), (E+3,None))
        self.assertEqual(self.parse(b"1", start=1, count=0), (E+1,None))
        inp, work, out = Buffer(b"12.5"), Buffer(2112, fill=0xff), Buffer(8)
        for _ in range(20):
            self.assertEqual(self.decode(self.decimal.pc_decimal64_parse(inp.ptr,inp.size,0,4,work.ptr,work.size,out.ptr,out.size)),0)
            self.assertEqual(int.from_bytes(out.bytes(),"little"),as_bits(12.5))

    def test_07_full_borrow_limit_and_sticky_tail(self):
        limit = 1048576
        self.assertEqual(self.parse(b"1."+b"0"*(limit-3)+b"1"), (0,as_bits(1.0)))
        middle = exact_decimal((Fraction(1)+Fraction(as_float(0x3ff0000000000001)))/2).encode()
        source = middle+b"0"*(limit-len(middle)-1)+b"1"
        self.assertEqual(self.parse(source), (0,0x3ff0000000000001))
        self.assertEqual(self.parse(b"0"*(limit-1)+b"1"), (0,as_bits(1.0)))
        self.assertEqual(self.parse(b"0e"+b"9"*(limit-2)), (0,0))
        self.assertEqual(self.parse(b"1e"+b"9"*(limit-2)), (E+1,None))
        self.assertEqual(self.parse(b"-1e-"+b"9"*(limit-4)), (0,1<<63))

    def test_08_short_capacity_atomicity(self):
        source = Buffer(b"1.25")
        for wlen, olen in ((0,8), (2111,8), (2112,0), (2112,7)):
            work, out = Buffer(wlen,fill=0xa5), Buffer(olen,fill=0xcc)
            result = self.decode(self.decimal.pc_decimal64_parse(
                source.ptr,source.size,0,source.size,work.ptr,work.size,out.ptr,out.size))
            self.assertEqual(result,E+2)
            self.assertEqual(work.bytes(),b"\xa5"*wlen); self.assertEqual(out.bytes(),b"\xcc"*olen)
            work.assert_canaries();out.assert_canaries()
        work, out = Buffer(2112), Buffer(8,fill=0xcc)
        result=self.decimal.pc_decimal64_parse(source.ptr,source.size,0,source.size,work.ptr,work.size,work.ptr,8)
        self.assertNotEqual(result>>32,0)

    def test_09_position_syntax_and_negative_zero(self):
        for text in (b"",b"PT",b"PTS",b"pt1S",b"PT1s",b" PT1S",b"PT1S ",b"PT-1S",
                     b"PTNaNS",b"PTinfS",b"PT1e309S",b"PT-5e-324S"):
            self.assertEqual(self.parse(text,position=True),(E+1,None))
        for text, bits in ((b"PT-0S",1<<63),(b"PT-1e-400S",1<<63),
                           (b"PT+1.S",as_bits(1.0)),(b"PT.1S",as_bits(0.1))):
            self.assertEqual(self.parse(text,position=True),(0,bits))

    def test_10_position_short_capacity(self):
        source=Buffer(b"PT1.25S")
        for wlen,tlen,olen in ((2111,8,8),(2112,7,8),(2112,8,7)):
            work,temp,out=Buffer(wlen,fill=0xa5),Buffer(tlen,fill=0x93),Buffer(olen,fill=0xcc)
            result=self.decode(self.position.pc_audiohook_position_parse(
                source.ptr,source.size,work.ptr,work.size,temp.ptr,temp.size,out.ptr,out.size))
            self.assertEqual(result,E+2);self.assertEqual(out.bytes(),b"\xcc"*olen)
            for b in (work,temp,out):b.assert_canaries()
        work,out=Buffer(2111,fill=0xa5),Buffer(320,fill=0xcc)
        self.assertEqual(self.decode(self.position.pc_audiohook_position_format(
            as_bits(1.0),work.ptr,work.size,out.ptr,out.size)),E+2)
        self.assertEqual(out.bytes(),b"\xcc"*320)

    def test_11_format_ties_capacity_and_extremes(self):
        for bits, text in ((0,"PT0.000S"),(1<<63,"PT-0.000S"),(as_bits(0.0625),"PT0.062S"),
                           (as_bits(0.1875),"PT0.188S"),(1,"PT0.000S")):
            self.assertEqual(self.format(bits),(len(text),text))
            for cap in range(len(text)):
                self.assertEqual(self.format(bits,cap),(E+2,None))
            self.assertEqual(self.format(bits,len(text)),(len(text),text))
        length,text=self.format(0x7fefffffffffffff)
        self.assertEqual(length,316);self.assertTrue(text.endswith(".000S"))
        for cap in (0,7,300,315):self.assertEqual(self.format(0x7fefffffffffffff,cap),(E+2,None))
        for bits in (0x7ff0000000000000,0xfff0000000000000,0x7ff0000000000001,0xbff0000000000000):
            self.assertEqual(self.format(bits),(E+1,None))

    def test_12_direct_source_bound_claims(self):
        for module in (self.decimal,self.position):
            claims=module.hia_receipt["artifacts"]["shared"]["claims"]
            self.assertTrue(claims["direct_machine_code"])
            for key in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
                self.assertFalse(claims[key])
            self.assertEqual(digest(module.hia_artifact.read_bytes()),
                             module.hia_receipt["artifacts"]["shared"]["artifact_sha256"])
        self.assertEqual(self.manifest["actual_rust_calls"],16896)

if __name__ == "__main__":
    start=time.monotonic()
    suite=unittest.defaultTestLoader.loadTestsFromTestCase(NumericPositions)
    result=unittest.TextTestRunner(verbosity=2).run(suite)
    report={"tests":result.testsRun,"failures":len(result.failures),"errors":len(result.errors),
            "skips":len(result.skipped),"seconds":round(time.monotonic()-start,3),
            "calls":COUNTS,"live_rust_calls":ORACLE.calls if ORACLE else 0,
            "source_sha256":digest(Path(__file__).read_bytes())}
    if hasattr(NumericPositions,"manifest"):
        report["original_controls"]=NumericPositions.manifest["raw_sha256"]
    if os.environ.get("PIPECAT_DECIMAL64_REPORT"):
        Path(os.environ["PIPECAT_DECIMAL64_REPORT"]).write_text(json.dumps(report,indent=2)+"\n")
    print(json.dumps(report,sort_keys=True))
    sys.exit(0 if result.wasSuccessful() and not result.skipped else 1)
