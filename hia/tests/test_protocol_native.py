#!/usr/bin/env python3
"""Execute HIA base64 and UTF-8 against independent standard-library oracles."""
from __future__ import annotations

import argparse
import base64
import binascii
from collections import Counter
import ctypes as C
import hashlib
import json
from pathlib import Path
import random
import sys
import time
import unittest

from native import Buffer, load_module


MAX_EXTENT = 1 << 20
INVALID = 0x80000001
CAPACITY = 0x80000002
ALPHABET = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/"
COUNTS = Counter()
MODULES = {}


def record_module(name, library):
    receipt = library.hia_receipt
    MODULES[name] = {
        "source_sha256": receipt["source_sha256"], "core_sha256": receipt["core_sha256"],
        "abi_sha256": receipt["abi_sha256"], "compiler": receipt["compiler"],
        "artifact_sha256": receipt["artifacts"]["shared"]["artifact_sha256"],
        "claims": receipt["artifacts"]["shared"]["claims"], "exports": receipt["exports"],
    }


def canonical_decode(wire):
    """Python's strict alphabet check plus independently re-encoded pad bits."""
    try:
        decoded = base64.b64decode(wire, validate=True)
    except (binascii.Error, ValueError):
        return None
    return decoded if base64.b64encode(decoded) == wire else None


def utf8_oracle(wire):
    try:
        wire.decode("utf-8", errors="strict")
    except UnicodeDecodeError:
        return INVALID
    return 0


class Base64Native(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/base64")
        record_module("protocol/base64", cls.lib)

    def encode(self, raw):
        expected = base64.b64encode(raw)
        capacity = min(MAX_EXTENT, len(expected) + 5)
        source, output = Buffer(raw), Buffer(capacity, fill=0xA5)
        status = self.lib.pc_base64_encode(source.ptr, source.size, output.ptr, output.size)
        self.assertEqual(status, len(expected), raw[:32].hex())
        observed = output.bytes()
        self.assertTrue(observed[:status] == expected, "base64 encoding differs from stdlib")
        self.assertEqual(observed[status:], bytes([0xA5]) * (capacity - status))
        self.assertTrue(source.bytes() == raw, "read-only input changed")
        source.assert_canaries()
        output.assert_canaries()
        COUNTS["base64_encode_calls"] += 1
        return observed[:status]

    def decode(self, wire):
        expected = canonical_decode(wire)
        capacity = 17 if expected is None else min(MAX_EXTENT, len(expected) + 5)
        source, output = Buffer(wire), Buffer(capacity, fill=0xA5)
        before = output.bytes()
        size = self.lib.pc_base64_decoded_len(source.ptr, source.size)
        status = self.lib.pc_base64_decode(source.ptr, source.size, output.ptr, output.size)
        if expected is None:
            self.assertEqual((size, status), (INVALID, INVALID), wire[:32].hex())
            self.assertEqual(output.bytes(), before, "malformed input partially modified output")
            COUNTS["base64_invalid_records"] += 1
        else:
            self.assertEqual((size, status), (len(expected), len(expected)), wire[:32].hex())
            self.assertTrue(output.bytes()[:status] == expected, "base64 decoding differs from stdlib")
            self.assertEqual(output.bytes()[status:], bytes([0xA5]) * (capacity - status))
        self.assertTrue(source.bytes() == wire, "read-only input changed")
        source.assert_canaries()
        output.assert_canaries()
        COUNTS["base64_decode_calls"] += 1
        COUNTS["base64_decoded_len_calls"] += 1
        return None if expected is None else output.bytes()[:status]

    def roundtrip(self, raw):
        self.assertEqual(self.decode(self.encode(raw)), raw)

    def test_rfc4648_vectors_and_full_alphabet(self):
        vectors = [(b"", b""), (b"f", b"Zg=="), (b"fo", b"Zm8="), (b"foo", b"Zm9v"),
                   (b"foob", b"Zm9vYg=="), (b"fooba", b"Zm9vYmE="), (b"foobar", b"Zm9vYmFy")]
        for raw, wire in vectors:
            self.assertEqual(self.encode(raw), wire)
            self.assertEqual(self.decode(wire), raw)
        for value in range(256):
            expected = ALPHABET.index(value) if value in ALPHABET else 255
            self.assertEqual(self.lib.pc_b64_digit(value), expected)
        for value, symbol in enumerate(ALPHABET):
            self.assertEqual(self.lib.pc_b64_char(value), symbol)
        COUNTS["rfc4648_vectors"] = len(vectors)
        COUNTS["base64_scalar_alphabet_cases"] = 320

    def test_every_one_and_two_byte_value(self):
        for value in range(256):
            self.roundtrip(bytes([value]))
        for value in range(65536):
            self.roundtrip(value.to_bytes(2, "big"))
        COUNTS["base64_one_byte_values"] = 256
        COUNTS["base64_two_byte_values"] = 65536

    def test_range_decoding_and_offset_output_are_atomic(self):
        rng = random.Random(260114)
        for size in range(160):
            raw = rng.randbytes(size)
            wire = base64.b64encode(raw)
            prefix, suffix = rng.randbytes(size % 11), b'\xffinvalid suffix'
            source = Buffer(prefix + wire + suffix)
            for offset in (0, 1, 7, 31):
                out = Buffer(offset + size + 9, fill=0xCC)
                self.assertEqual(self.lib.pc_base64_decoded_range_len(
                    source.ptr, source.size, len(prefix), len(wire)), size)
                self.assertEqual(self.lib.pc_base64_decode_range_at(
                    source.ptr, source.size, len(prefix), len(wire), out.ptr, out.size, offset), size)
                self.assertEqual(out.bytes(), b'\xcc' * offset + raw + b'\xcc' * 9)
                source.assert_canaries(); out.assert_canaries()
            out = Buffer(size + 3, fill=0xCC)
            self.assertEqual(self.lib.pc_base64_decode_range(
                source.ptr, source.size, len(prefix), len(wire), out.ptr, out.size), size)
            self.assertEqual(out.bytes(), raw + b'\xcc' * 3)
        source, out = Buffer(b'!Zm9v?'), Buffer(16, fill=0xCC)
        for start, length in [(7, 0), ((1 << 64) - 1, 0), (1, (1 << 64) - 1),
                              (1, 6), (1, 3), (0, 4), (2, 4)]:
            self.assertEqual(self.lib.pc_base64_decoded_range_len(source.ptr, source.size, start, length), INVALID)
            self.assertEqual(self.lib.pc_base64_decode_range_at(
                source.ptr, source.size, start, length, out.ptr, out.size, 0), INVALID)
            self.assertEqual(out.bytes(), b'\xcc' * 16)
        for offset in (17, 1 << 63, (1 << 64) - 1):
            self.assertEqual(self.lib.pc_base64_decode_range_at(
                source.ptr, source.size, 1, 4, out.ptr, out.size, offset), INVALID)
        for offset in (14, 15, 16):
            self.assertEqual(self.lib.pc_base64_decode_range_at(
                source.ptr, source.size, 1, 4, out.ptr, out.size, offset), CAPACITY)
        self.assertEqual(out.bytes(), b'\xcc' * 16)
        self.assertEqual(self.lib.pc_base64_decode_range_at(
            source.ptr, source.size, source.size, 0, out.ptr, out.size, out.size), 0)
        late = Buffer(b'prefix' + base64.b64encode(bytes(180)) + b'Zm9=tail')
        self.assertEqual(self.lib.pc_base64_decode_range_at(late.ptr, late.size, 6, 244,
                                                           out.ptr, out.size, 3), INVALID)
        self.assertEqual(out.bytes(), b'\xcc' * 16)
        source.assert_canaries(); late.assert_canaries(); out.assert_canaries()
        COUNTS['base64_selected_ranges'] = 800

    def test_padding_bits_and_invalid_alphabet(self):
        # All second-digit values for every first digit exercise every single-
        # byte canonical value and every nonzero discarded-bit alternative.
        for first in ALPHABET:
            for second in ALPHABET:
                self.decode(bytes([first, second]) + b"==")
        for third in ALPHABET:
            self.decode(b"Zm" + bytes([third]) + b"=")
        for position in range(4):
            for byte in range(256):
                if byte not in ALPHABET:
                    wire = bytearray(b"Zm9v")
                    wire[position] = byte
                    self.decode(bytes(wire))
        for wire in (b"=", b"====", b"A", b"AAA", b"AA", b"Zg", b"Zg=", b"Zg===",
                     b"Zg==\n", b"Zg== ", b"Zg==Zg==", b"Zm9v=", b"Zm9v====",
                     b"Zh==", b"Zm9=", b"A=AA", b"AA=A", b"Zm9_", b"Zm-9", b"\xffAAA"):
            self.decode(wire)
        COUNTS["base64_pad_bit_groups"] = 4096 + 64
        COUNTS["base64_invalid_alphabet_positions"] = 4 * (256 - 64)

    def test_deterministic_random_and_aligned_chunks(self):
        rng = random.Random(0x50495045)
        for _ in range(512):
            self.roundtrip(rng.randbytes(rng.randrange(0, 8193)))
        for _ in range(4096):
            self.decode(rng.randbytes(rng.randrange(0, 257)))
        raw = rng.randbytes(4099)
        wire = base64.b64encode(raw)
        for width in (3, 6, 21, 96, 303, 1023):
            combined = b"".join(self.encode(raw[start:start + width]) for start in range(0, len(raw), width))
            self.assertEqual(combined, wire)
        for width in (4, 12, 28, 128, 512, 1024):
            combined = b"".join(self.decode(wire[start:start + width]) for start in range(0, len(wire), width))
            self.assertEqual(combined, raw)
        # A whole-buffer validator cannot accept a split code group as a stream.
        for cut in (1, 2, 3):
            self.assertIsNone(self.decode(b"Zm9v"[:cut]))
        COUNTS["base64_random_roundtrips"] = 512
        COUNTS["base64_random_wire_records"] = 4096
        COUNTS["base64_aligned_chunk_widths"] = 12

    def test_error_paths_preserve_entire_destination(self):
        cases = (b"f", b"fo", b"foo", b"foobar", bytes(range(16)))
        for raw in cases:
            wire = base64.b64encode(raw)
            for fn, data, need in ((self.lib.pc_base64_encode, raw, len(wire)),
                                   (self.lib.pc_base64_decode, wire, len(raw))):
                for capacity in range(need):
                    source, output = Buffer(data), Buffer(capacity, fill=0x79)
                    before = output.bytes()
                    self.assertEqual(fn(source.ptr, source.size, output.ptr, output.size), CAPACITY)
                    self.assertEqual(output.bytes(), before)
                    self.assertEqual(source.bytes(), data)
                    source.assert_canaries()
                    output.assert_canaries()
                    COUNTS["base64_capacity_refusals"] += 1

        for suffix in (b"!!!!", b"Zh==", b"Zm9=", b"====", b"AAA", b"Zg==AAAA"):
            self.decode(b"Zm9v" * 4096 + suffix)
            COUNTS["base64_late_invalid_atomicity"] += 1
        # Invalid syntax takes precedence over an otherwise insufficient output.
        source, output = Buffer(b"Zm9v" * 4 + b"!!!!"), Buffer(0)
        self.assertEqual(self.lib.pc_base64_decode(source.ptr, source.size, output.ptr, 0), INVALID)
        output.assert_canaries()

    def test_encoding_at_offset_preserves_prefix_and_tail(self):
        rng = random.Random(44317)
        for size in range(129):
            raw = rng.randbytes(size)
            encoded = base64.b64encode(raw)
            source = Buffer(raw)
            for offset in (0, 1, 7, 31):
                output = Buffer(offset + len(encoded) + 5, fill=0xA5)
                result = self.lib.pc_base64_encode_at(source.ptr, source.size,
                                                       output.ptr, output.size, offset)
                self.assertEqual(result, len(encoded))
                self.assertEqual(output.bytes(), b'\xa5' * offset + encoded + b'\xa5' * 5)
                source.assert_canaries(); output.assert_canaries()
                self.assertEqual(source.bytes(), raw)
            output = Buffer(13, fill=0xA5)
            for offset in (14, (1 << 64) - 1):
                result = self.lib.pc_base64_encode_at(source.ptr, source.size,
                                                       output.ptr, output.size, offset)
                self.assertEqual(result, INVALID)
                self.assertEqual(output.bytes(), b'\xa5' * 13)
            if encoded:
                result = self.lib.pc_base64_encode_at(source.ptr, source.size,
                                                       output.ptr, output.size, 13)
                self.assertEqual(result, CAPACITY)
                self.assertEqual(output.bytes(), b'\xa5' * 13)

    def test_mib_limit_and_foreign_buffer_guards(self):
        raw = (bytes(range(256)) * 3072)
        self.assertEqual(len(raw), MAX_EXTENT * 3 // 4)
        for trim in (0, 1, 2):
            self.roundtrip(raw[:len(raw) - trim])
        source = Buffer(bytes([7]) * MAX_EXTENT)
        output = Buffer(MAX_EXTENT, fill=0x19)
        self.assertEqual(self.lib.pc_base64_encode(source.ptr, source.size, output.ptr, output.size), CAPACITY)
        self.assertEqual(output.bytes(), bytes([0x19]) * MAX_EXTENT)
        for fn in (self.lib.pc_base64_encode, self.lib.pc_base64_decode):
            data, destination = Buffer(b"AAAA"), Buffer(16, fill=0x42)
            before = destination.bytes()
            self.assertEqual(fn(data.ptr, MAX_EXTENT + 1, destination.ptr, destination.size), 1 << 32)
            self.assertEqual(fn(data.ptr, data.size, destination.ptr, MAX_EXTENT + 1), 1 << 32)
            self.assertEqual(fn(None, 1, destination.ptr, destination.size), 2 << 32)
            self.assertEqual(fn(data.ptr, data.size, None, 1), 2 << 32)
            self.assertEqual(fn(data.ptr, data.size, data.ptr, data.size), 4 << 32)
            self.assertEqual(fn(None, 0, None, 0), 0)
            self.assertEqual(destination.bytes(), before)
            self.assertEqual(data.bytes(), b"AAAA")
            data.assert_canaries()
            destination.assert_canaries()
            COUNTS["base64_abi_guard_cases"] += 6
        fn = self.lib.pc_base64_decoded_len
        self.assertEqual(fn(None, 0), 0)
        self.assertEqual(fn(None, 1), 2 << 32)
        self.assertEqual(fn(source.ptr, MAX_EXTENT + 1), 1 << 32)
        source.assert_canaries()
        output.assert_canaries()
        COUNTS["base64_abi_guard_cases"] += 3
        COUNTS["base64_mib_encoded_boundaries"] = 3


class UTF8Native(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/utf8")
        record_module("protocol/utf8", cls.lib)

    def check(self, data):
        source = Buffer(data)
        result = self.lib.pc_utf8_validate(source.ptr, source.size)
        expected = utf8_oracle(data)
        self.assertEqual(result, expected, data[:48].hex())
        self.assertTrue(source.bytes() == data, "UTF-8 input changed")
        source.assert_canaries()
        COUNTS["utf8_native_calls"] += 1
        return result

    def test_every_unicode_scalar_in_bounded_batches(self):
        batch = bytearray()
        scalar_count = 0
        batches = 0
        for point in range(0x110000):
            if 0xD800 <= point <= 0xDFFF:
                continue
            encoded = chr(point).encode("utf-8")
            if len(batch) + len(encoded) > 65536:
                self.assertEqual(self.check(bytes(batch)), 0)
                batch.clear()
                batches += 1
            batch.extend(encoded)
            scalar_count += 1
        if batch:
            self.assertEqual(self.check(bytes(batch)), 0)
            batches += 1
        self.assertEqual(scalar_count, 1112064)
        COUNTS["unicode_scalars_exercised"] = scalar_count
        COUNTS["unicode_scalar_batches"] = batches

    def test_every_one_and_two_byte_sequence(self):
        for value in range(256):
            self.check(bytes([value]))
        for value in range(65536):
            self.check(value.to_bytes(2, "big"))
        COUNTS["utf8_one_byte_values"] = 256
        COUNTS["utf8_two_byte_values"] = 65536

    def test_boundaries_truncation_and_random_mutations(self):
        valid = (b"", b"\0", b"\x7f", b"\xc2\x80", b"\xdf\xbf", b"\xe0\xa0\x80",
                 b"\xed\x9f\xbf", b"\xee\x80\x80", b"\xef\xbb\xbf", b"\xef\xbf\xbf",
                 b"\xf0\x90\x80\x80", b"\xf4\x8f\xbf\xbf", "中文🙂é".encode())
        invalid = (b"\x80", b"\xc0\x80", b"\xc1\xbf", b"\xe0\x80\xaf", b"\xed\xa0\x80",
                   b"\xed\xbf\xbf", b"\xf0\x80\x80\xaf", b"\xf4\x90\x80\x80",
                   b"\xf5\x80\x80\x80", b"\xfe", b"\xff", b"\xc2", b"\xe1\x80",
                   b"\xf1\x80\x80", b"\xf1A\x80\x80")
        for data in valid:
            self.assertEqual(self.check(data), 0)
        for data in invalid:
            self.assertEqual(self.check(data), INVALID)
            self.assertEqual(self.check(b"valid ASCII" * 1024 + data), INVALID)
        rng = random.Random(0x55544638)
        for _ in range(16384):
            self.check(rng.randbytes(rng.randrange(0, 65)))
        for _ in range(2048):
            points = [rng.randrange(0x110000) for _ in range(rng.randrange(1, 17))]
            data = b"".join(chr(p).encode("utf-8") for p in points if not 0xD800 <= p <= 0xDFFF)
            self.assertEqual(self.check(data), 0)
            if data:
                cut = rng.randrange(len(data))
                self.check(data[:cut])
                changed = bytearray(data)
                changed[cut] = rng.randrange(256)
                self.check(bytes(changed))
        COUNTS["utf8_random_byte_records"] = 16384
        COUNTS["utf8_random_scalar_records"] = 2048
        COUNTS["utf8_boundary_vectors"] = len(valid) + len(invalid)

    def test_mib_and_wrapper_limits(self):
        self.assertEqual(self.check(b"a" * MAX_EXTENT), 0)
        self.assertEqual(self.check(b"a" * (MAX_EXTENT - 4) + b"\xf4\x8f\xbf\xbf"), 0)
        self.assertEqual(self.check(b"a" * (MAX_EXTENT - 3) + b"\xf4\x8f\xbf"), INVALID)
        source = Buffer(b"valid")
        self.assertEqual(self.lib.pc_utf8_validate(source.ptr, MAX_EXTENT + 1), 1 << 32)
        self.assertEqual(self.lib.pc_utf8_validate(None, 1), 2 << 32)
        self.assertEqual(self.lib.pc_utf8_validate(None, 0), 0)
        self.assertEqual(source.bytes(), b"valid")
        source.assert_canaries()
        COUNTS["utf8_mib_boundary_cases"] = 3
        COUNTS["utf8_abi_guard_cases"] = 3


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    started = time.monotonic()
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__]))
    report = dict(schema="pipecat.hia.protocol-native-test.v1", status="PASS" if result.wasSuccessful() else "FAIL",
                  tests_run=result.testsRun, failure_count=len(result.failures), error_count=len(result.errors),
                  elapsed_seconds=round(time.monotonic() - started, 3), python=sys.version,
                  test_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  counts=dict(COUNTS), modules=MODULES, native_execution_exercised=True,
                  provider_integration_qualified=False, whole_project_rewritten=False,
                  scope="bounded canonical base64 and complete-buffer UTF-8; direct native kernels")
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({key: report[key] for key in ("status", "tests_run", "elapsed_seconds", "counts")}, sort_keys=True))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
