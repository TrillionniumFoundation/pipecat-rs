"""Direct native DTMF with retained and live unchanged original Rust controls."""
from __future__ import annotations
import array
import ctypes as C
from decimal import Decimal, localcontext
import hashlib
import json
import math
import os
from pathlib import Path
import random
import struct
import sys
import unittest
from native import Buffer, HIA_ROOT, load_module
import build_dtmf_oracle as original

KEY, SMALL, RATE, AMPLITUDE = 0x80000001, 0x80000002, 0x80000003, 0x80000004
NYQUIST, PROFILE, LENGTH, UTF8 = 0x80000005, 0x80000006, 0x80000007, 0x80000008
EXTENT, MASK = 1 << 20, (1 << 64) - 1
CHARS = b"1234567890#*"
LOWS = (697,697,697,770,770,770,852,852,852,941,941,941)
HIGHS = (1209,1336,1477,1209,1336,1477,1209,1336,1477,1336,1477,1209)
FIXTURE = Path(__file__).with_name("data") / "dtmf_original.json"

def bits(value):
    return struct.unpack("<Q", struct.pack("<d", value))[0]

def number(value):
    return struct.unpack("<d", struct.pack("<Q", value))[0]

def digest(value):
    return hashlib.sha256(value).hexdigest()

def samples(value):
    data = array.array("h"); data.frombytes(value)
    if sys.byteorder != "little": data.byteswap()
    return data

def decimal_sin(value):
    # Stable independent high-precision selection of near-halfway test inputs.
    with localcontext() as ctx:
        ctx.prec = 90
        x = Decimal.from_float(value)
        square, term, result = x*x, x, x
        for k in range(1, 90):
            term = -term * square / Decimal(2*k*(2*k+1))
            result += term
        return float(result)

def retained_specs():
    rows = []
    def add(name,key,rate,duration,amplitude):
        rows.append(dict(name=name,key=key,rate=rate,duration=duration,
                         amplitude_bits=f"{bits(amplitude):016x}"))
    for key in range(12):
        add(f"original-500ms-{key}",key,8000,500,0.5)
        add(f"nyquist-next-{key}",key,2*HIGHS[key]+1,17,1.0)
    for i, rate in enumerate((3001,7999,8001,11025,16000,22050,44100,48000,96000,192000)):
        add(f"rate-{rate}",i%12,rate,11,(i+1)/11)
    for i, amplitude in enumerate((0.0,-0.0,number(1),number(0x0010000000000000),
                                   number(bits(1.0)-1),1.0)):
        add(f"amplitude-{i}",i,8000,5,amplitude)
    for key in range(12):
        for index in (1,4,6,7):
            t = index / 8000.0
            unit = (decimal_sin(math.tau*LOWS[key]*t)
                    + decimal_sin(math.tau*HIGHS[key]*t)) * 32767.0 / 2.0
            magnitude = abs(unit)
            target = math.floor(magnitude*0.731) + 0.5
            center = bits(target/magnitude)
            for direction in (-1,0,1):
                add(f"halfway-{key}-{index}-{direction}",key,8000,1,number(center+direction))
    return rows

def python_pcm(key,rate,duration,amplitude_bits):
    amplitude = number(amplitude_bits)
    result = bytearray()
    low, high = math.tau*LOWS[key], math.tau*HIGHS[key]
    for index in range(rate*duration//1000):
        t = index/float(rate)
        value = (math.sin(low*t)+math.sin(high*t))*amplitude*32767.0/2.0
        rounded = math.floor(abs(value)+0.5)
        if value < 0: rounded = -rounded
        result += struct.pack("<h",max(-32768,min(32767,rounded)))
    return bytes(result)

class DtmfNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("audio/dtmf")
        path = os.environ.get("PIPECAT_DTMF_ORACLE")
        cls.oracle = original.load(path) if path else None
        cls.calls = cls.compared = cls.max_error = 0
        cls.fixture = json.loads(FIXTURE.read_text())
        f = cls.fixture
        if (f.get("schema") != "pipecat.hia.dtmf-original.v1"
            or f["original_sources"] != original.source_hashes()
            or f["adapter_sha256"] != original.digest(original.ADAPTER)
            or f["builder_sha256"] != original.digest(original.__file__)
            or [r["input"] for r in f["cases"]] != retained_specs()):
            raise AssertionError("retained DTMF controls do not bind current original sources")
        if (f["oracle_receipt"]["rust_release"] != original.RELEASE
            or f["oracle_receipt"]["production_dependency"] is not False
            or f["oracle_receipt"]["original_sources"] != f["original_sources"]):
            raise AssertionError("invalid original DTMF fixture provenance")

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(dtmf_live_original=cls.oracle is not None,
                              paired_original_calls=cls.calls, compared_samples=cls.compared,
                              max_pcm_lsb_error=cls.max_error,
                              retained_original_cases=len(cls.fixture["cases"])),sort_keys=True))

    def compare_pcm(self, got, expected):
        self.assertEqual(len(got),len(expected))
        a,b = samples(got),samples(expected)
        worst = max((abs(x-y) for x,y in zip(a,b)),default=0)
        self.assertLessEqual(worst,1)
        type(self).compared += len(a)
        type(self).max_error = max(type(self).max_error,worst)

    def scalar(self, name, value, expected):
        result = getattr(self.lib,"pc_dtmf_"+name)(value)
        self.assertEqual(result,expected)
        if self.oracle:
            self.assertEqual(result,getattr(self.oracle,"oracle_dtmf_"+name)(value))
            type(self).calls += 1
        return result

    def parse(self, raw, expected):
        source = Buffer(raw)
        result = self.lib.pc_dtmf_parse(source.ptr,source.size)
        self.assertEqual(result,expected)
        if self.oracle:
            self.assertEqual(result,self.oracle.oracle_dtmf_parse(source.ptr,source.size))
            type(self).calls += 1
        self.assertEqual(source.bytes(),raw); source.assert_canaries()

    def size(self,key,rate,duration,amplitude,expected=0,capacity=16):
        info=Buffer(capacity,fill=0xCC)
        result=self.lib.pc_dtmf_generated_bytes(key,rate,duration,amplitude,info.ptr,info.size)
        self.assertEqual(result,expected)
        if result == 0:
            size=struct.unpack("<Q",info.bytes()[:8])[0]
            self.assertEqual(size,2*(rate*duration//1000))
            self.assertEqual(info.bytes()[8:],b"\xCC"*(capacity-8))
        else:
            size=None; self.assertEqual(info.bytes(),b"\xCC"*capacity)
        if self.oracle:
            other=Buffer(capacity,fill=0xCC)
            status=self.oracle.oracle_dtmf_generated_bytes(key,rate,duration,amplitude,other.ptr,other.size)
            self.assertEqual((result,info.bytes()),(status,other.bytes()))
            type(self).calls += 1; other.assert_canaries()
        info.assert_canaries()
        return size

    def generate(self,key,rate,duration,amplitude,expected=None,capacity=None,reference=True):
        needed=2*(rate*duration//1000)
        if capacity is None: capacity=min(EXTENT,needed+17) if expected is None else 64
        output=Buffer(capacity,fill=0xCC)
        result=self.lib.pc_dtmf_generate(key,rate,duration,amplitude,output.ptr,output.size)
        if expected is None: expected=needed
        self.assertEqual(result,expected,(key,rate,duration,amplitude))
        if result >= KEY:
            value=None; self.assertEqual(output.bytes(),b"\xCC"*capacity)
        else:
            value=output.bytes()[:result]
            self.assertEqual(result,needed)
            self.assertEqual(output.bytes()[result:],b"\xCC"*(capacity-result))
        if self.oracle:
            other=Buffer(capacity,fill=0xCC)
            status=self.oracle.oracle_dtmf_generate(key,rate,duration,amplitude,other.ptr,other.size)
            self.assertEqual(status,result)
            if result < KEY:
                self.compare_pcm(value,other.bytes()[:status])
                self.assertEqual(other.bytes()[status:],b"\xCC"*(capacity-status))
            else: self.assertEqual(other.bytes(),output.bytes())
            type(self).calls += 1; other.assert_canaries()
        elif reference and value is not None:
            self.compare_pcm(value,python_pcm(key,rate,duration,amplitude))
        output.assert_canaries()
        return value

    def test_01_native_and_retained_original_pcm(self):
        claims=self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for field in ("fallback_used","c_codegen_used","rust_codegen_used","llvm_codegen_used","assembler_used"):
            self.assertFalse(claims[field])
        self.assertEqual(len(self.fixture["cases"]),184)
        for case in self.fixture["cases"]:
            p=case["input"]; expected=bytes.fromhex(case["pcm_hex"])
            self.assertEqual(digest(expected),case["pcm_sha256"])
            value=self.generate(p["key"],p["rate"],p["duration"],int(p["amplitude_bits"],16),reference=False)
            self.compare_pcm(value,expected)
            self.assertEqual(value[:2],b"\0\0")

    def test_02_keypad_characters_and_frequencies(self):
        for key, char in enumerate(CHARS):
            self.scalar("as_char",key,char)
            self.scalar("low_frequency",key,LOWS[key])
            self.scalar("high_frequency",key,HIGHS[key])
            self.scalar("parse_char",char,key); self.parse(bytes([char]),key)
        for char in list(range(256))+[0x7ff,0x800,0xd7ff,0xd800,0xdfff,0xe000,0x1f4ac,0x10ffff,0x110000,0xffffffff]:
            expected=CHARS.index(char) if 0 <= char < 256 and char in CHARS else KEY
            self.scalar("parse_char",char,expected)
        for key in (12,13,255,65535,0x80000000,0xffffffff):
            for name in ("as_char","low_frequency","high_frequency"):
                self.scalar(name,key,KEY)

    def test_03_string_shape_and_utf8(self):
        for value in ("","12","1 ","12\0","💬x","秘密","##","1"*EXTENT):
            self.parse(value.encode(),LENGTH)
        for value in ("A"," ","\0","💬","é","秘","𝟙"):
            self.parse(value.encode(),KEY)
        for raw in (b"\xff",b"\xc0\x80",b"\xed\xa0\x80",b"\xf4\x90\x80\x80",
                    b"1\x80",b"12\xff",b"\xc2",b"\xe2\x82",b"\xf0\x9f\x92"):
            self.parse(raw,UTF8)
        rng=random.Random(0x44544d46)
        for _ in range(300):
            char=rng.randrange(0x110000)
            if 0xd800<=char<=0xdfff: continue
            value=chr(char).encode()
            self.parse(value,CHARS.index(char) if 0 <= char < 256 and char in CHARS else KEY)
            self.parse(value+b"1",LENGTH)

    def test_04_admission_error_order_and_capacity_atomicity(self):
        failures=[
            (12,0,0,bits(float("nan")),KEY),
            (0,0,0,bits(float("nan")),RATE),
            (0,1,0,bits(float("nan")),AMPLITUDE),
            (0,1,0,bits(0.0),NYQUIST),
            (0,8000,50,bits(-1.0),AMPLITUDE),
            (0,8000,50,bits(1.0)+1,AMPLITUDE),
            (0,8000,50,0x8000000000000001,AMPLITUDE),
            (0,8000,50,bits(float("inf")),AMPLITUDE),
            (0,8000,50,bits(float("-inf")),AMPLITUDE),
            (0,8000,50,0x7ff0000000000001,AMPLITUDE),
            (0,8000,50,0xfff8000000000001,AMPLITUDE),
            (0,0xffffffff,0xffffffff,bits(-1.0),AMPLITUDE),
        ]
        for key,rate,duration,amp,error in failures:
            self.size(key,rate,duration,amp,error,capacity=0)
            self.generate(key,rate,duration,amp,error,capacity=0)
        for key,high in enumerate(HIGHS):
            for rate in (1,high*2-1,high*2):
                self.size(key,rate,0,bits(0.0),NYQUIST)
                self.generate(key,rate,0,bits(0.0),NYQUIST)
            self.generate(key,high*2+1,0,bits(1.0),capacity=0)
        for capacity in range(8):
            self.size(0,8000,500,bits(0.5),SMALL,capacity=capacity)
        self.generate(0,8000,1,bits(0.5),SMALL,capacity=15)
        self.generate(0,8000,1,bits(0.5),capacity=16)
        self.generate(0,8000,1,bits(0.5),capacity=17)

    def test_05_generated_rates_durations_amplitudes(self):
        rng=random.Random(0x51a7c0de)
        for i in range(80):
            key=rng.randrange(12)
            rate=rng.choice((HIGHS[key]*2+1,3001,7999,8000,11025,16000,44100,48000,96000))
            duration=rng.randrange(31); amplitude=rng.random()
            value=self.generate(key,rate,duration,bits(amplitude))
            self.size(key,rate,duration,bits(amplitude))
            self.assertTrue(all(abs(s)<=math.ceil(amplitude*32767) for s in samples(value)))
        for key in range(12):
            for rate in (2*HIGHS[key]+1,8000,0xffffffff):
                self.generate(key,rate,0,bits(1.0),capacity=0)
                self.size(key,rate,0,bits(1.0))
        for raw in (bits(0.0),bits(-0.0),1,0x0010000000000000):
            value=self.generate(11,8000,7,raw)
            self.assertEqual(value,b"\0"*112)

    def test_06_wide_phase_reduction_against_original_sin(self):
        values=[0.0,-0.0,number(1),-number(1),104.999,105.0,106.0,1647097.0,-1647097.0]
        for turns in (0,1,2,3,4,66,67,1024,65535,262143,524287,1048573,1048574):
            center=turns*(math.pi/2.0)
            for x in (center,math.nextafter(center,-math.inf),math.nextafter(center,math.inf),
                      center-1e-8,center+1e-8):
                if abs(x)<=1647097:
                    values.extend((x,-x))
        rng=random.Random(0x524544554345)
        values.extend(rng.uniform(-1647097,1647097) for _ in range(2000))
        for x in values:
            got=self.lib.pc_dtmf_sin(bits(x))
            expected=bits(math.sin(x))
            if self.oracle:
                expected=self.oracle.oracle_dtmf_sin(bits(x)); type(self).calls += 1
            self.assertTrue(math.isfinite(number(got)))
            self.assertLessEqual(abs(number(got)-number(expected)),2e-15,(x,got,expected))
            if x==0: self.assertEqual(got,expected)
        for x in (math.nextafter(1647097.0,math.inf),-1647098.0,float("inf"),float("-inf"),float("nan")):
            self.assertEqual(self.lib.pc_dtmf_sin(bits(x)),0x7ff8000000000000)

    def test_07_exact_extent_and_large_phase_native_pcm(self):
        cases=[(10,4096,128000),(10,2955,177424),(1,524288000,1)]
        for key,rate,duration in cases:
            expected=2*(rate*duration//1000)
            self.assertIn(expected,(EXTENT,EXTENT-2))
            value=self.generate(key,rate,duration,bits(1.0),capacity=EXTENT)
            self.assertEqual(len(value),expected)
            self.size(key,rate,duration,bits(1.0))
        for key,rate,duration in ((10,4096,128001),(1,524289000,1),(0,0xffffffff,0xffffffff)):
            self.assertGreater(self.size(key,rate,duration,bits(0.5)),EXTENT)
            self.generate(key,rate,duration,bits(0.5),PROFILE,capacity=0)

    def test_08_dual_tone_frequency_and_peak(self):
        # One second gives integral cycles and an independent Fourier amplitude control.
        for key in range(12):
            value=samples(self.generate(key,8000,1000,bits(0.5)))
            def amplitude(frequency):
                sine=sum(v*math.sin(math.tau*frequency*i/8000) for i,v in enumerate(value))
                cosine=sum(v*math.cos(math.tau*frequency*i/8000) for i,v in enumerate(value))
                return 2*math.hypot(sine,cosine)/len(value)
            self.assertLess(abs(amplitude(LOWS[key])-32767*0.25),1.0)
            self.assertLess(abs(amplitude(HIGHS[key])-32767*0.25),1.0)
            self.assertLess(amplitude(2000),1.0)
            self.assertLessEqual(max(abs(v) for v in value),16384)

    def test_09_borrowed_guards_unaligned_buffers_and_tails(self):
        self.assertEqual(self.lib.pc_dtmf_parse(None,1),2<<32)
        self.assertEqual(self.lib.pc_dtmf_parse(None,EXTENT+1),1<<32)
        self.assertEqual(self.lib.pc_dtmf_parse(C.c_void_p(MASK-3),8),3<<32)
        self.assertEqual(self.lib.pc_dtmf_generate(0,8000,0,bits(0.5),None,0),0)
        self.assertEqual(self.lib.pc_dtmf_generate(0,8000,1,bits(0.5),None,0),SMALL)
        self.assertEqual(self.lib.pc_dtmf_generate(0,8000,1,bits(0.5),None,1),2<<32)
        self.assertEqual(self.lib.pc_dtmf_generate(0,8000,1,bits(0.5),None,EXTENT+1),1<<32)
        self.assertEqual(self.lib.pc_dtmf_generate(0,8000,1,bits(0.5),C.c_void_p(MASK-3),8),3<<32)
        self.assertEqual(self.lib.pc_dtmf_generated_bytes(0,8000,1,bits(0.5),None,0),SMALL)
        source=Buffer(b"!5?")
        self.assertEqual(self.lib.pc_dtmf_parse(C.c_void_p(source.ptr.value+1),1),4)
        output=Buffer(32,fill=0xCC)
        status=self.lib.pc_dtmf_generate(0,8000,1,bits(0.5),C.c_void_p(output.ptr.value+1),17)
        self.assertEqual(status,16)
        self.compare_pcm(output.bytes()[1:17],python_pcm(0,8000,1,bits(0.5)))
        self.assertEqual(output.bytes()[:1]+output.bytes()[17:],b"\xCC"*16)
        info=Buffer(17,fill=0xCC)
        self.assertEqual(self.lib.pc_dtmf_generated_bytes(0,8000,1,bits(0.5),C.c_void_p(info.ptr.value+1),8),0)
        self.assertEqual(info.bytes(),b"\xCC"+struct.pack("<Q",16)+b"\xCC"*8)
        for item in (source,output,info): item.assert_canaries()

if __name__ == "__main__":
    unittest.main(verbosity=2)
