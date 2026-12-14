"""Execute HIA AWS EventStream against independent bytes, CRCs and optional original Rust."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest
import zlib
from native import Buffer, HIA_ROOT, load_module

INVALID, SMALL, LARGE = 0x80000001, 0x80000002, 0x80000003
MASK, EXTENT = (1 << 64) - 1, 1 << 20
AUDIO_HEADERS = [(b":content-type", b"application/octet-stream"),
                 (b":event-type", b"AudioEvent"), (b":message-type", b"event")]

def framed(raw_headers=b"", payload=b""):
    first = struct.pack(">II", len(raw_headers) + len(payload) + 16, len(raw_headers))
    body = first + struct.pack(">I", zlib.crc32(first)) + raw_headers + payload
    return body + struct.pack(">I", zlib.crc32(body))

def prelude(total, headers=0):
    first = struct.pack(">II", total, headers)
    return first + struct.pack(">I", zlib.crc32(first))

def constructed(headers, payload=b""):
    """Construct typed input and expected descriptors without decoding it."""
    raw, rows = bytearray(), []
    for name, kind, value in headers:
        if isinstance(name, str): name = name.encode()
        name_at = 12 + len(raw) + 1
        raw += bytes([len(name)]) + name + bytes([kind])
        value_at, bits = 12 + len(raw), 0
        if kind in (0, 1):
            data, bits = b"", int(kind == 0)
        elif kind in (2, 3, 4, 5, 8):
            width = {2: 1, 3: 2, 4: 4, 5: 8, 8: 8}[kind]
            data, bits = int(value).to_bytes(width, "big", signed=True), value & MASK
        else:
            data = value.encode() if isinstance(value, str) else bytes(value)
            if kind in (6, 7):
                raw += struct.pack(">H", len(data)); value_at += 2
            elif kind != 9: raise AssertionError(kind)
        raw += data
        rows.append((name, (name_at, len(name), kind, value_at, len(data), bits)))
    return framed(raw, payload), [row for _, row in sorted(rows)]

def string_inputs(pairs):
    strings, rows = bytearray(), []
    for name, value in pairs:
        if isinstance(name, str): name = name.encode()
        if isinstance(value, str): value = value.encode()
        name_at = len(strings); strings += name
        value_at = len(strings); strings += value
        rows.append(struct.pack("<4Q", name_at, len(name), value_at, len(value)))
    return b"".join(rows), bytes(strings)

class AwsEventStreamNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/aws_eventstream")
        cls.oracle, cls.oracle_calls = None, 0
        oracle_path = os.environ.get("PIPECAT_AWS_EVENTSTREAM_ORACLE")
        if oracle_path:
            artifact = Path(oracle_path)
            receipt = json.loads(artifact.with_name("aws-eventstream-oracle.build.json").read_text())
            digest = lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
            if (receipt.get("schema") != "pipecat.hia.aws-eventstream-oracle-build.v1"
                    or receipt.get("test_only") is not True
                    or receipt["source_sha256"] != digest(HIA_ROOT.parent / "rust/crates/pipecat-aws-common/src/eventstream.rs")
                    or receipt["bridge_sha256"] != digest(Path(__file__).with_name("aws_eventstream_oracle.rs"))
                    or receipt["artifact_sha256"] != digest(artifact)
                    or receipt["source_lock_sha256"] != digest(HIA_ROOT.parent / "rust/Cargo.lock")):
                raise AssertionError("original oracle receipt does not bind current source/artifact")
            cls.oracle = C.CDLL(str(artifact))
            for name in ("decode", "prelude"):
                fn = getattr(cls.oracle, "aws_oracle_" + name)
                fn.argtypes = [C.c_void_p, C.c_uint64, C.c_uint64, C.c_void_p, C.c_uint64]
                fn.restype = C.c_uint32
            cls.oracle.aws_oracle_encode.argtypes = [C.c_void_p, C.c_uint64] * 3 + [C.c_uint64, C.c_void_p, C.c_uint64]
            cls.oracle.aws_oracle_encode.restype = C.c_uint32

    @classmethod
    def tearDownClass(cls):
        print(json.dumps({"aws_eventstream_live_original_oracle": cls.oracle is not None,
                          "paired_original_calls": cls.oracle_calls}, sort_keys=True))

    def check_oracle(self, entry, args, status, expected, capacity):
        if self.oracle is None: return
        out = Buffer(capacity, fill=0xCC)
        self.assertEqual(getattr(self.oracle, entry)(*args, out.ptr, out.size), status, entry)
        self.assertEqual(out.bytes(), expected, entry)
        out.assert_canaries(); type(self).oracle_calls += 1

    def decode(self, raw, limit=MASK, capacity=6176):
        source, out = Buffer(raw), Buffer(capacity, fill=0xCC)
        status = self.lib.pc_aws_eventstream_decode(source.ptr, source.size, limit, out.ptr, out.size)
        validated = self.lib.pc_aws_eventstream_validate(source.ptr, source.size, limit)
        self.assertEqual(source.bytes(), raw)
        source.assert_canaries(); out.assert_canaries()
        if status >= INVALID:
            self.assertEqual(out.bytes(), b"\xCC" * capacity)
            if status != SMALL: self.assertEqual(validated, status)
            metadata, rows = None, []
        else:
            self.assertEqual(validated, status)
            metadata = struct.unpack("<4Q", out.bytes()[:32])
            self.assertEqual(metadata[0], status)
            rows = list(struct.iter_unpack("<6Q", out.bytes()[32:32 + 48 * status]))
            self.assertEqual(out.bytes()[32 + 48 * status:], b"\xCC" * (capacity - 32 - 48 * status))
        self.check_oracle("aws_oracle_decode", [source.ptr, source.size, limit], status, out.bytes(), capacity)
        return status, metadata, rows

    def validate_prelude(self, raw, limit=MASK, capacity=16):
        source, out = Buffer(raw), Buffer(capacity, fill=0xCC)
        status = self.lib.pc_aws_eventstream_validate_prelude(source.ptr, source.size, limit, out.ptr, out.size)
        source.assert_canaries(); out.assert_canaries()
        if status: self.assertEqual(out.bytes(), b"\xCC" * capacity)
        else: self.assertEqual(out.bytes()[16:], b"\xCC" * (capacity - 16))
        self.check_oracle("aws_oracle_prelude", [source.ptr, source.size, limit], status, out.bytes(), capacity)
        return status, out.bytes()

    def encode(self, pairs, payload=b"", limit=MASK, capacity=None, raw_inputs=None):
        records, strings = string_inputs(pairs) if raw_inputs is None else raw_inputs
        descriptor, values, body = Buffer(records), Buffer(strings), Buffer(payload)
        if capacity is None: capacity = min(EXTENT, len(strings) + len(pairs) * 4 + len(payload) + 64)
        out = Buffer(capacity, fill=0xCC)
        args = [descriptor.ptr, descriptor.size, values.ptr, values.size, body.ptr, body.size, limit]
        status = self.lib.pc_aws_eventstream_encode(*args, out.ptr, out.size)
        for b in (descriptor, values, body, out): b.assert_canaries()
        self.assertEqual((descriptor.bytes(), values.bytes(), body.bytes()), (records, strings, payload))
        if status >= INVALID:
            self.assertEqual(out.bytes(), b"\xCC" * capacity); actual = b""
        else:
            self.assertEqual(out.bytes()[status:], b"\xCC" * (capacity - status)); actual = out.bytes()[:status]
        self.check_oracle("aws_oracle_encode", args, status, out.bytes(), capacity)
        return status, actual

    def test_01_direct_native_source_bound_receipt(self):
        claims = self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertIs(claims["direct_machine_code"], True)
        for key in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertIs(claims[key], False)
        self.assertEqual([v["module"] for v in self.lib.hia_receipt["inputs"]],
                         ["protocol/utf8", "protocol/aws_eventstream"])
        self.assertEqual(self.lib.pc_aws_eventstream_decoded_bytes(0), 32)
        self.assertEqual(self.lib.pc_aws_eventstream_decoded_bytes(128), 6176)
        for value in (129, 1 << 32, MASK): self.assertEqual(self.lib.pc_aws_eventstream_decoded_bytes(value), 0)

    def test_02_crc_vectors_arbitrary_chunking_and_seed(self):
        rng = random.Random(904613)
        for body in (b"", b"123456789", bytes(range(256)), b"\0" * 300, rng.randbytes(8193), rng.randbytes(EXTENT)):
            src = Buffer(body)
            self.assertEqual(self.lib.pc_aws_crc32(src.ptr, src.size), zlib.crc32(body))
            for seed in (0, 1, 0xFFFFFFFF, 0x12345678):
                self.assertEqual(self.lib.pc_aws_crc32_extend(seed, src.ptr, src.size), zlib.crc32(body, seed))
            src.assert_canaries()
        body = rng.randbytes(257)
        for split in range(len(body) + 1):
            first, second = Buffer(body[:split]), Buffer(body[split:])
            seed = self.lib.pc_aws_crc32(first.ptr, first.size)
            self.assertEqual(self.lib.pc_aws_crc32_extend(seed, second.ptr, second.size), zlib.crc32(body))

    def test_03_all_header_types_signed_limits_and_order(self):
        headers = [
            ("z-true", 0, True), ("z-false", 1, False), ("byte-min", 2, -128), ("byte-max", 2, 127),
            ("short-min", 3, -32768), ("short-max", 3, 32767),
            ("int-min", 4, -(1 << 31)), ("int-max", 4, (1 << 31) - 1),
            ("long-min", 5, -(1 << 63)), ("long-max", 5, (1 << 63) - 1),
            ("bytes", 6, b"\0\xFF\x80"), ("empty-bytes", 6, b""),
            ("text", 7, "你好\x00🙂"), ("empty-text", 7, ""), ("time", 8, -(1 << 63)),
            ("uuid", 9, bytes(range(16))), ("\x00", 0, True), ("a", 1, False), ("aa", 1, False)]
        raw, expected = constructed(headers, b"\xFFopaque\x00payload")
        status, metadata, rows = self.decode(raw)
        self.assertEqual(status, len(headers)); self.assertEqual(rows, expected)
        self.assertEqual(raw[metadata[1]:metadata[1] + metadata[2]], b"\xFFopaque\x00payload")
        self.assertEqual(metadata[3], len(raw))
        self.assertEqual(self.decode(framed())[1:], ((0, 12, 0, 16), []))

    def test_04_generated_typed_frames_and_encoders(self):
        rng = random.Random(409311)
        for case in range(240):
            headers = []
            for i in range(rng.randrange(33)):
                name, kind = ("k%03d-%03d" % (case, i)).encode(), rng.randrange(10)
                if kind in (0, 1): value = bool(kind == 0)
                elif kind in (2, 3, 4, 5, 8):
                    bits = {2: 8, 3: 16, 4: 32, 5: 64, 8: 64}[kind]
                    value = rng.randrange(-(1 << (bits - 1)), 1 << (bits - 1))
                elif kind == 6: value = rng.randbytes(rng.randrange(70))
                elif kind == 7: value = rng.choice(["", "x\r\n", "é", "你🙂", "\0zero"]) * rng.randrange(12)
                else: value = rng.randbytes(16)
                headers.append((name, kind, value))
            rng.shuffle(headers); payload = rng.randbytes(rng.randrange(300))
            raw, expected = constructed(headers, payload)
            self.assertEqual(self.decode(raw)[2], expected)
            pairs = [(name, str(value)) for name, _, value in headers]
            reference, _ = constructed([(n, 7, v) for n, v in pairs], payload)
            self.assertEqual(self.encode(pairs, payload), (len(reference), reference))

    def test_05_string_lookup_matches_typed_map(self):
        raw, _ = constructed([("empty", 7, ""), ("text", 7, "hello🙂"), ("bool", 0, True),
                              ("blob", 6, b"not text")])
        src = Buffer(raw)
        for name, expected in [(b"empty", b""), (b"text", "hello🙂".encode()),
                               (b"bool", None), (b"blob", None), (b"absent", None), (b"", None)]:
            key, info = Buffer(name), Buffer(24, fill=0xCC)
            status = self.lib.pc_aws_eventstream_header(src.ptr, src.size, key.ptr, key.size, MASK, info.ptr, info.size)
            at, length = struct.unpack("<2Q", info.bytes()[:16])
            self.assertEqual(status, int(expected is not None)); self.assertEqual(info.bytes()[16:], b"\xCC" * 8)
            if expected is None: self.assertEqual((at, length), (0, 0))
            else: self.assertEqual(raw[at:at + length], expected)
            key.assert_canaries(); info.assert_canaries()
        bad, out = Buffer(b"\xFF"), Buffer(16, fill=0xCC)
        self.assertEqual(self.lib.pc_aws_eventstream_header(src.ptr, src.size, bad.ptr, bad.size, MASK, out.ptr, out.size), INVALID)
        self.assertEqual(out.bytes(), b"\xCC" * 16)

    def test_06_prelude_arithmetic_limits_and_incremental_admission(self):
        for total, headers in [(16, 0), (17, 1), (131088, 131072), (1 << 31, 0), (0xFFFFFFFF, 131072)]:
            raw = prelude(total, headers)
            self.assertEqual(self.validate_prelude(raw), (0, struct.pack("<2Q", total, headers)))
            self.assertEqual(self.validate_prelude(raw, total - 1)[0], LARGE)
            for split in range(12): self.assertEqual(self.validate_prelude(raw[:split])[0], INVALID)
        for total, headers in [(0, 0), (15, 0), (16, 1), (131089, 131073)]:
            self.assertEqual(self.validate_prelude(prelude(total, headers))[0], INVALID)
        self.assertEqual(self.validate_prelude(prelude(16) + b"\0")[0], INVALID)
        for bit in range(96):
            raw = bytearray(prelude(100, 13)); raw[bit // 8] ^= 1 << (bit % 8)
            self.assertEqual(self.validate_prelude(raw)[0], INVALID)
        self.assertEqual(self.validate_prelude(prelude(16), capacity=15)[0], SMALL)
        self.assertEqual(self.validate_prelude(prelude(16), capacity=31)[1][16:], b"\xCC" * 15)

    def test_07_truncations_crc_and_total_length_are_atomic(self):
        raw, _ = constructed([("text", 7, "complete"), ("id", 9, bytes(range(16)))], b"payload")
        for end in range(len(raw)): self.assertEqual(self.decode(raw[:end])[0], INVALID)
        for i in range(len(raw)):
            for bit in (0, 7):
                changed = bytearray(raw); changed[i] ^= 1 << bit
                self.assertEqual(self.decode(changed)[0], INVALID)
        self.assertEqual(self.decode(raw + b"x")[0], INVALID)
        self.assertEqual(self.decode(raw, len(raw) - 1)[0], LARGE)
        self.assertEqual(self.decode(b"", 0)[0], INVALID)
        self.assertEqual(self.decode(b"x", 0)[0], LARGE)
        self.assertEqual(self.decode(raw, capacity=32 + 48 * 2 - 1)[0], SMALL)

    def test_08_header_grammar_invalid_utf8_and_repaired_crc(self):
        invalid = [b"\0", b"\1", b"\1a", b"\2a\0", b"\1a\x0A", b"\1a\xFF",
                   b"\1\xFF\0", b"\2\xC0\xAF\0", b"\3\xED\xA0\x80\0",
                   b"\1a\7\0\1\xFF", b"\1a\7\0\2\xF0\x9F", b"\1a\6\0", b"\1a\6\xFF\xFFx"]
        for kind, width in [(2, 1), (3, 2), (4, 4), (5, 8), (8, 8), (9, 16)]:
            invalid.extend(b"\1a" + bytes([kind]) + bytes(n) for n in range(width))
        for bad in invalid:
            self.assertEqual(self.decode(framed(bad))[0], INVALID, bad)
            self.assertEqual(self.decode(framed(b"\1z\0" + bad))[0], INVALID, bad)
        good, expected = constructed([(b"\0", 6, b"\xFF"), ("😀", 7, "𐀀")], b"\xFF")
        self.assertEqual(self.decode(good)[2], expected)

    def test_09_duplicate_names_and_exact_header_count(self):
        for name in (b"x", "你好".encode(), b"\0"):
            raw, _ = constructed([(name, 0, True), ("middle", 7, "x"), (name, 1, False)])
            self.assertEqual(self.decode(raw)[0], INVALID)
            self.assertEqual(self.encode([(name, "a"), (name, "b")])[0], INVALID)
        pairs = [("h%03d" % i, str(i)) for i in range(128)]
        raw, expected = constructed([(n, 7, v) for n, v in reversed(pairs)])
        self.assertEqual(self.decode(raw)[0], 128); self.assertEqual(self.decode(raw)[2], expected)
        self.assertEqual(self.encode(pairs)[0], len(raw))
        # The 129th header count check precedes that header's grammar.
        self.assertEqual(self.decode(framed(raw[12:-4] + b"\0"))[0], LARGE)
        self.assertEqual(self.encode(pairs + [("extra", "x")])[0], LARGE)
        self.assertLess(self.encode([("é", "a"), ("e\u0301", "b")])[0], INVALID)

    def test_10_header_byte_limit_and_string_field_bounds(self):
        pairs = [(b"a", b"x" * 65535), (b"b", b"x" * 65527)]
        raw, _ = constructed([(n, 7, v) for n, v in pairs])
        self.assertEqual(len(raw), 131088); self.assertEqual(self.encode(pairs), (len(raw), raw))
        self.assertEqual(self.decode(raw)[0], 2)
        self.assertEqual(self.encode([(b"a", b"x" * 65535), (b"b", b"x" * 65528)])[0], LARGE)
        overflow, _ = constructed([(b"a", 7, b"x" * 65535), (b"b", 7, b"x" * 65528)])
        self.assertEqual(self.decode(overflow)[0], INVALID)
        name = b"x" * 255
        self.assertLess(self.encode([(name, b"")])[0], INVALID)
        for pairs in [[(b"", b"x")], [(name + b"x", b"")], [(b"a", b"x" * 65536)],
                      [(b"\xFF", b"x")], [(b"a", b"\xFF")]]:
            self.assertEqual(self.encode(pairs)[0], INVALID)

    def test_11_encode_limits_capacity_and_descriptor_integrity(self):
        pairs = [(b"b", b"two"), (b"a", b"one")]
        raw, _ = constructed([(n, 7, v) for n, v in pairs], b"body")
        self.assertEqual(self.encode(pairs, b"body", len(raw), len(raw)), (len(raw), raw))
        self.assertEqual(self.encode(pairs, b"body", len(raw) - 1)[0], LARGE)
        self.assertEqual(self.encode(pairs, b"body", capacity=len(raw) - 1)[0], SMALL)
        self.assertEqual(self.encode([], b"", 15)[0], LARGE)
        self.assertEqual(self.encode([]), (16, framed()))
        for desc in (b"x", b"x" * 31, b"x" * 33):
            self.assertEqual(self.encode([], raw_inputs=(desc, b""))[0], INVALID)
        for row in [(MASK, 1, 0, 0), (0, MASK, 0, 0), (0, 1, MASK, 0), (0, 1, 1, MASK),
                    (2, 1, 0, 0), (0, 1, 0, 2)]:
            self.assertEqual(self.encode([], raw_inputs=(struct.pack("<4Q", *row), b"x"))[0], INVALID)
        # Read-only slices may overlap. Unselected bytes need not be UTF-8.
        desc = struct.pack("<4Q", 0, 1, 0, 1)
        self.assertEqual(self.encode([], raw_inputs=(desc, b"x\xFF"))[1], constructed([(b"x", 7, b"x")])[0])

    def test_12_encoded_size_and_one_mib_profile(self):
        descriptors, strings = string_inputs(AUDIO_HEADERS)
        d, s, p, out = Buffer(descriptors), Buffer(strings), Buffer(b"abc"), Buffer(32, fill=0xCC)
        self.assertEqual(self.lib.pc_aws_eventstream_encoded_size(
            d.ptr, d.size, s.ptr, s.size, p.ptr, p.size, MASK, out.ptr, out.size), 0)
        self.assertEqual(out.bytes(), struct.pack("<2Q", 107, 88) + b"\xCC" * 16)
        payload = b"x" * (EXTENT - 16); raw = framed(b"", payload)
        self.assertEqual(len(raw), EXTENT)
        self.assertEqual(self.decode(raw)[1], (0, 12, len(payload), EXTENT))
        self.assertEqual(self.encode([], payload, capacity=EXTENT), (EXTENT, raw))
        large, empty, info = Buffer(b"x" * EXTENT), Buffer(0), Buffer(16)
        self.assertEqual(self.lib.pc_aws_eventstream_encoded_size(
            empty.ptr, 0, empty.ptr, 0, large.ptr, large.size, MASK, info.ptr, info.size), 0)
        self.assertEqual(struct.unpack("<2Q", info.bytes()), (EXTENT + 16, 0))
        self.assertEqual(self.encode([], large.bytes(), capacity=EXTENT)[0], SMALL)

    def test_13_audio_event_exact_encoding_and_refusals(self):
        for size in (0, 1, 2, 17, 4096, EXTENT - 104):
            payload = bytes((i * 19) & 255 for i in range(size))
            expected, _ = constructed([(n, 7, v) for n, v in AUDIO_HEADERS], payload)
            src = Buffer(payload)
            out = Buffer(len(expected) + (0 if len(expected) == EXTENT else 7), fill=0xCC)
            result = self.lib.pc_aws_eventstream_audio(src.ptr, src.size, MASK, out.ptr, out.size)
            self.assertEqual(result, len(expected)); self.assertEqual(out.bytes()[:result], expected)
            self.assertEqual(out.bytes()[result:], b"\xCC" * (out.size - result))
            out.assert_canaries(); src.assert_canaries()
        src, out = Buffer(b"x"), Buffer(105, fill=0xCC)
        self.assertEqual(self.lib.pc_aws_eventstream_audio(src.ptr, src.size, 104, out.ptr, out.size), LARGE)
        self.assertEqual(self.lib.pc_aws_eventstream_audio(src.ptr, src.size, MASK, out.ptr, 104), SMALL)
        self.assertEqual(out.bytes(), b"\xCC" * 105)

    def test_14_foreign_buffer_guards_and_immutable_outputs(self):
        raw, _ = constructed([("a", 7, "b")]); src, out = Buffer(raw), Buffer(128, fill=0xCC)
        self.assertEqual(self.lib.pc_aws_eventstream_decode(src.ptr, src.size, MASK, src.ptr, src.size), 4 << 32)
        self.assertEqual(self.lib.pc_aws_eventstream_decode(None, 1, MASK, out.ptr, out.size), 2 << 32)
        self.assertEqual(self.lib.pc_aws_eventstream_validate(None, EXTENT + 1, MASK), 1 << 32)
        self.assertEqual(self.lib.pc_aws_eventstream_validate(C.c_void_p(MASK - 3), 16, MASK), 3 << 32)
        self.assertEqual(self.lib.pc_aws_crc32(None, 0), 0)
        self.assertEqual(self.lib.pc_aws_eventstream_audio(src.ptr, src.size, MASK, src.ptr, src.size), 4 << 32)
        self.assertEqual(src.bytes(), raw); self.assertEqual(out.bytes(), b"\xCC" * 128)
        src.assert_canaries(); out.assert_canaries()

    def test_15_unaligned_input_and_output(self):
        raw, expected = constructed([("b", 5, -999), ("a", 7, "é")], b"body")
        src, out = Buffer(b"!" + raw + b"?"), Buffer(1 + 32 + 48 * 2 + 1, fill=0xCC)
        result = self.lib.pc_aws_eventstream_decode(C.c_void_p(src.ptr.value + 1), len(raw), MASK,
                                                   C.c_void_p(out.ptr.value + 1), out.size - 2)
        self.assertEqual(result, 2)
        self.assertEqual(list(struct.iter_unpack("<6Q", out.bytes()[33:-1])), expected)
        self.assertEqual((out.bytes()[0], out.bytes()[-1]), (0xCC, 0xCC))
        src.assert_canaries(); out.assert_canaries()

if __name__ == "__main__":
    unittest.main(verbosity=2)
