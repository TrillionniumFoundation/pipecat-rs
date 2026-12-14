"""Deterministic finite-decimal/AudioHook controls from actual Rust execution."""
from __future__ import annotations
import argparse, base64, ctypes as C, hashlib, json, math, random, struct, zlib
from decimal import Decimal, localcontext
from fractions import Fraction
from pathlib import Path
from native import Buffer

ROOT = Path(__file__).resolve().parents[2]
GOLDEN = Path(__file__).with_name("fixtures") / "decimal64_original.json"
E = 0x80000000
SOURCES = {
    "genesys": ROOT / "rust/crates/pipecat-protocol/src/genesys.rs",
    "lock": ROOT / "rust/Cargo.lock",
    "bridge": Path(__file__).with_name("decimal64_oracle.rs"),
    "builder": Path(__file__).with_name("build_decimal64_oracle.py"),
}

def digest(data):
    return hashlib.sha256(data).hexdigest()

def as_bits(value):
    return struct.unpack("<Q", struct.pack("<d", value))[0]

def as_float(bits):
    return struct.unpack("<d", struct.pack("<Q", bits))[0]

def exact_decimal(value):
    assert value >= 0
    n, d = value.numerator, value.denominator
    assert d & (d - 1) == 0
    k = d.bit_length() - 1
    if k == 0:
        return str(n)
    s = str(n * 5**k).rjust(k + 1, "0")
    return s[:-k] + "." + s[-k:]

def decimal_cases():
    basic = [
        "", "0", "-0", "+0", "00", "1", "+1", "-1", ".1", "1.",
        "01.00", "-.5", "+.5", "1.e3", "1.E+03", "0e-9999999999",
        "0e9999999999", "-0e99999999999999", "1e999999999999",
        "-1e-999999999999", "NaN", "nan", "NAN", "inf", "INF",
        "Infinity", "-Infinity", "+nan", " 1", "1 ", "\t1", "1\n",
        "1_0", "0x1p0", ".", "+.", "-", "+", "1e", "1e+", "1e-",
        "1.2.3", "1e2e3", "1\x00", "\u0661", "\uff11",
        "1.7976931348623157e308", "1.7976931348623158e308",
        "1.7976931348623159e308", "2.2250738585072014e-308",
        "2.2250738585072011e-308", "4.9406564584124654e-324",
        "2.4703282292062327e-324", "2.4703282292062328e-324",
    ]
    for s in basic:
        yield s.encode()
    yield b"\xff"
    yield b"1\x80"
    for exponent in range(-350, 351):
        for coefficient in ("1", "-1", "12345678901234567", "0.99999999999999999"):
            yield (coefficient + "e" + str(exponent)).encode()
    rng = random.Random(604103)
    for _ in range(2200):
        yield repr(as_float(rng.getrandbits(64))).encode()
    for i in range(1200):
        width = rng.randint(800, 1400) if i % 5 == 0 else rng.randint(1, 55)
        digits = str(rng.randint(1, 9)) + "".join(str(rng.randrange(10)) for _ in range(width - 1))
        dot = rng.randrange(width + 1)
        target = rng.randint(-350, 320)
        sign = "-" if rng.randrange(2) else "+"
        yield (sign + digits[:dot] + "." + digits[dot:] + "e" + str(target - dot + 1)).encode()
    edges = [0, 1, 2, 3, 0xffffffffffffe, 0xfffffffffffff,
             0x10000000000000, 0x3fefffffffffffff, 0x3ff0000000000000,
             0x3ff0000000000001, 0x7feffffffffffffe, 0x7fefffffffffffff]
    edges += [rng.randrange(0x7ff0000000000000) for _ in range(48)]
    with localcontext() as ctx:
        ctx.prec = 4000
        epsilon = Decimal(1).scaleb(-2000)
        for bits in edges:
            a = Fraction(as_float(bits))
            b = Fraction(2**1024) if bits == 0x7fefffffffffffff else Fraction(as_float(bits + 1))
            midpoint = exact_decimal((a + b) / 2)
            for text in (midpoint, format(Decimal(midpoint) - epsilon, "f"),
                         format(Decimal(midpoint) + epsilon, "f")):
                yield text.encode()
                yield ("-" + text).encode()

def format_cases():
    yield from (0, 1 << 63, 1, 0xfffffffffffff, 0x10000000000000,
                0x3ff0000000000000, 0x7fefffffffffffff,
                0x7ff0000000000000, 0xfff0000000000000, 0x7ff8000000000001,
                0x7ff0000000000001, 0xbff0000000000000)
    rng = random.Random(650231)
    for exponent in range(2047):
        yield (exponent << 52) | rng.getrandbits(52)
    for _ in range(1000):
        yield rng.getrandbits(64)
    for i in range(1, 200):
        value = i / 16
        yield as_bits(value)
        yield as_bits(math.nextafter(value, 0.0))
        yield as_bits(math.nextafter(value, math.inf))

class Original:
    def __init__(self, path):
        path = Path(path).resolve()
        self.receipt = json.loads(path.with_name("oracle-build.json").read_text())
        if self.receipt["schema"] != "pipecat.decimal64.original.v1":
            raise RuntimeError("incorrect oracle schema")
        for name, source in SOURCES.items():
            if self.receipt["inputs"][name] != digest(source.read_bytes()):
                raise RuntimeError("oracle input changed: " + name)
        if self.receipt["library_sha256"] != digest(path.read_bytes()):
            raise RuntimeError("oracle artifact changed")
        if not self.receipt["rustc"].startswith("rustc 1.98.0 "):
            raise RuntimeError("oracle Rust release is not pinned")
        self.library = C.CDLL(str(path))
        for name in ("decimal64_original", "audiohook_position_original"):
            f = getattr(self.library, name)
            f.argtypes = [C.c_void_p, C.c_size_t, C.c_void_p]
            f.restype = C.c_uint32
        self.library.audiohook_position_format_original.argtypes = [C.c_uint64, C.c_void_p, C.c_size_t]
        self.library.audiohook_position_format_original.restype = C.c_uint32
        self.calls = 0

    def parse(self, source, position=False):
        inp, out = Buffer(source), Buffer(8, fill=0xcc)
        f = self.library.audiohook_position_original if position else self.library.decimal64_original
        result = f(inp.ptr, inp.size, out.ptr)
        self.calls += 1
        inp.assert_canaries(); out.assert_canaries()
        assert inp.bytes() == source
        if result:
            assert out.bytes() == b"\xcc" * 8
            return result, None
        return result, int.from_bytes(out.bytes(), "little")

    def format(self, bits, capacity=320):
        out = Buffer(capacity, fill=0xcc)
        result = self.library.audiohook_position_format_original(bits, out.ptr, capacity)
        self.calls += 1
        out.assert_canaries()
        if result >= E:
            assert out.bytes() == b"\xcc" * capacity
            return result, None
        assert out.bytes()[result:] == b"\xcc" * (capacity - result)
        return result, out.bytes()[:result].decode("ascii")

def write_golden(path):
    original = Original(path)
    dec = []
    for source in decimal_cases():
        a, b = original.parse(source)
        c, d = original.parse(b"PT" + source + b"S", True)
        dec.append([digest(source), a, b, c, d])
    fmt = [[bits, *original.format(bits)] for bits in format_cases()]
    raw = json.dumps({"decimal": dec, "format": fmt}, separators=(",", ":")).encode()
    manifest = {
        "schema": "pipecat.decimal64.original-controls.v1",
        "inputs": {name: digest(p.read_bytes()) for name, p in SOURCES.items()},
        "generator_sha256": digest(Path(__file__).read_bytes()),
        "oracle": original.receipt,
        "decimal_cases": len(dec), "format_cases": len(fmt), "actual_rust_calls": original.calls,
        "raw_sha256": digest(raw),
        "zlib_base64": base64.b64encode(zlib.compress(raw, 9)).decode(),
    }
    GOLDEN.parent.mkdir(exist_ok=True)
    GOLDEN.write_text(json.dumps(manifest, indent=2) + "\n")
    return {k: manifest[k] for k in ("decimal_cases", "format_cases", "actual_rust_calls")}

def golden():
    manifest = json.loads(GOLDEN.read_text())
    assert manifest["schema"] == "pipecat.decimal64.original-controls.v1"
    assert manifest["generator_sha256"] == digest(Path(__file__).read_bytes())
    assert manifest["inputs"] == {name: digest(p.read_bytes()) for name, p in SOURCES.items()}
    assert manifest["oracle"]["inputs"] == manifest["inputs"]
    assert manifest["oracle"]["rustc"].startswith("rustc 1.98.0 ")
    raw = zlib.decompress(base64.b64decode(manifest["zlib_base64"], validate=True))
    assert digest(raw) == manifest["raw_sha256"]
    data = json.loads(raw)
    assert len(data["decimal"]) == manifest["decimal_cases"]
    assert len(data["format"]) == manifest["format_cases"]
    assert manifest["actual_rust_calls"] == 2 * len(data["decimal"]) + len(data["format"])
    return data, manifest

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--oracle", required=True)
    args = parser.parse_args()
    print(json.dumps(write_golden(args.oracle), sort_keys=True))
