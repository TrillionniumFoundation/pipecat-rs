#!/usr/bin/env python3
"""Run native JSON grammar and token-span controls against Python's decoder."""
from __future__ import annotations

import argparse
from collections import Counter
import hashlib
import itertools
import json
from pathlib import Path
import random
import struct
import sys
import time
import unittest

from native import Buffer, load_module


MAX_EXTENT = 1 << 20
INVALID, CAPACITY, DEPTH = 0x80000001, 0x80000002, 0x80000003
ROOT_PARENT = (1 << 64) - 1
COUNTS = Counter()
MODULE = {}


class ObjectPairs(list):
    """Preserve duplicate names independently of a dictionary's overwrite rule."""


class NumberLexeme(str):
    """Prevent binary64 conversion and Python's large-integer conversion limit."""


class DepthExceeded(ValueError):
    pass


def reject_constant(value):
    raise ValueError("non-JSON numeric constant: " + value)


DECODER = json.JSONDecoder(parse_int=NumberLexeme, parse_float=NumberLexeme,
                           parse_constant=reject_constant, object_pairs_hook=ObjectPairs)


def tree_count(value, depth=0):
    if isinstance(value, ObjectPairs):
        if depth >= 128:
            raise DepthExceeded()
        count = 1
        for key, child in value:
            tree_count(key, depth + 1)
            count += 1 + tree_count(child, depth + 1)
        return count
    if isinstance(value, list):
        if depth >= 128:
            raise DepthExceeded()
        return 1 + sum(tree_count(child, depth + 1) for child in value)
    if isinstance(value, str) and any(0xD800 <= ord(ch) <= 0xDFFF for ch in value):
        raise ValueError("unpaired escaped surrogate")
    return 1


def oracle(data):
    try:
        text = data.decode("utf-8", errors="strict")
        value = DECODER.decode(text)
        return tree_count(value), text
    except DepthExceeded:
        return DEPTH, None
    except (ValueError, UnicodeError, RecursionError):
        return INVALID, None


def descriptor_oracle(text):
    """Recover byte spans using independent standard-library scalar decoders."""
    byte_offsets = [0]
    for ch in text:
        byte_offsets.append(byte_offsets[-1] + len(ch.encode("utf-8")))
    records = []

    def whitespace(at):
        while at < len(text) and text[at] in " \t\r\n":
            at += 1
        return at

    def parse(at, parent):
        start = at
        own = len(records)
        records.append(None)
        char = text[at]
        if char == "{":
            kind = 1
            at = whitespace(at + 1)
            while text[at] != "}":
                _, key_end = DECODER.raw_decode(text, at)
                records.append((8, byte_offsets[at], byte_offsets[key_end] - byte_offsets[at], own))
                at = whitespace(key_end)
                assert text[at] == ":"
                at = whitespace(at + 1)
                at = whitespace(parse(at, own))
                if text[at] == "}":
                    break
                assert text[at] == ","
                at = whitespace(at + 1)
            end = at + 1
        elif char == "[":
            kind = 2
            at = whitespace(at + 1)
            while text[at] != "]":
                at = whitespace(parse(at, own))
                if text[at] == "]":
                    break
                assert text[at] == ","
                at = whitespace(at + 1)
            end = at + 1
        else:
            _, end = DECODER.raw_decode(text, at)
            kind = {"\"": 3, "t": 5, "f": 6, "n": 7}.get(char, 4)
        records[own] = (kind, byte_offsets[start], byte_offsets[end] - byte_offsets[start], parent)
        return end

    parse(whitespace(0), ROOT_PARENT)
    return records


class JSONNative(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/json")
        receipt = cls.lib.hia_receipt
        MODULE.update(source_sha256=receipt["source_sha256"], core_sha256=receipt["core_sha256"],
                      abi_sha256=receipt["abi_sha256"], compiler=receipt["compiler"],
                      artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"],
                      claims=receipt["artifacts"]["shared"]["claims"], exports=receipt["exports"])

    def check(self, data, *, tokens=True, expected=None):
        count, text = oracle(data)
        if expected is not None:
            self.assertEqual(count, expected, "test expectation disagrees with independent oracle")
        capacity = 97 if count >= 0x80000000 else min(MAX_EXTENT, count * 32 + 7)
        source, output = Buffer(data), Buffer(capacity, fill=0xA5)
        before = output.bytes()
        actual = self.lib.pc_json_validate(source.ptr, source.size)
        scanned = self.lib.pc_json_scan(source.ptr, source.size, output.ptr, output.size)
        self.assertEqual(actual, count, data[:120].hex())
        if count >= 0x80000000:
            self.assertEqual(scanned, count, data[:120].hex())
            self.assertEqual(output.bytes(), before, "invalid JSON partially wrote token output")
            COUNTS["invalid_or_depth_records"] += 1
            observed = None
        elif count * 32 > MAX_EXTENT:
            self.assertEqual(scanned, CAPACITY)
            self.assertTrue(output.bytes() == before, "token extent refusal partially wrote output")
            COUNTS["token_extent_refusals"] += 1
            observed = None
        else:
            self.assertEqual(scanned, count, data[:120].hex())
            observed = list(struct.iter_unpack("<QQQQ", output.bytes()[:count * 32]))
            self.assertTrue(output.bytes()[count * 32:] == before[count * 32:], "token output tail changed")
            if tokens:
                independent = descriptor_oracle(text)
                first_diff = next(((i, a, b) for i, (a, b) in enumerate(zip(observed, independent)) if a != b), None)
                self.assertTrue(observed == independent, "descriptor mismatch: " + repr(first_diff))
                COUNTS["token_descriptors_compared"] += len(independent)
            for index, (kind, start, length, parent) in enumerate(observed):
                self.assertIn(kind, range(1, 9))
                self.assertLessEqual(start + length, len(data))
                self.assertGreater(length, 0)
                if index == 0:
                    self.assertEqual(parent, ROOT_PARENT)
                else:
                    self.assertLess(parent, index)
                    pk, ps, pl, _ = observed[parent]
                    self.assertIn(pk, (1, 2))
                    self.assertLess(ps, start)
                    self.assertLess(start + length, ps + pl)
            COUNTS["valid_records"] += 1
        self.assertTrue(source.bytes() == data, "read-only JSON input changed")
        source.assert_canaries()
        output.assert_canaries()
        COUNTS["validate_calls"] += 1
        COUNTS["scan_calls"] += 1
        return observed

    def test_values_duplicates_and_byte_spans(self):
        cases = [b"null", b"true", b"false", b"0", b"-0.12e+3", b"\"x\"", b"[]", b"{}",
                 b" \t\r\n{\"a\":[1,true,false,null,{},[]],\"b\":\"x\"}\n",
                 b'{"x":1,"x":2,"\\u0078":3}', b'["\\\"\\\\\\/\\b\\f\\n\\r\\t"]',
                 '{"中文":["🙂",{"é":"é"}]}'.encode(), b'{"":0,"\\u0000":"\\u0000"}']
        for data in cases:
            self.check(data)
        records = self.check(' {"键":"🙂","键":[1]} '.encode())
        self.assertEqual([r[0] for r in records], [1, 8, 3, 8, 2, 4])
        self.assertEqual([r[3] for r in records], [ROOT_PARENT, 0, 0, 0, 0, 4])
        COUNTS["named_value_vectors"] = len(cases) + 1

    def test_every_escaped_bmp_code_unit(self):
        for value in range(65536):
            self.check(('"\\u%04x"' % value).encode())
        for high in range(0xD800, 0xDC00):
            self.check(('"\\u%04X\\uDC00"' % high).encode(), expected=1)
        for low in range(0xDC00, 0xE000):
            self.check(('"\\uDBFF\\u%04X"' % low).encode(), expected=1)
        for data in (b'"\\uD800\\uD800"', b'"\\uDC00\\uDC00"', b'"\\uDC00\\uD800"',
                     b'"\\uD800 \\uDC00"', b'"\\uD800\\u0000"', b'"\\uD800\\uFFFF"',
                     b'"\\uDBFF\\uE000"', b'"\\uD800\\uDC0G"', b'{"\\uD800":0}'):
            self.check(data, expected=INVALID)
        COUNTS["bmp_escape_code_units"] = 65536
        COUNTS["high_and_low_surrogate_pair_boundaries"] = 2048

    def test_all_unicode_scalars_as_json_strings(self):
        batch = []
        scalars = 0
        for point in range(0x110000):
            if 0xD800 <= point <= 0xDFFF:
                continue
            batch.append(chr(point))
            scalars += 1
            if len(batch) == 4096:
                self.check(json.dumps("".join(batch), ensure_ascii=False).encode(), expected=1)
                batch.clear()
        if batch:
            self.check(json.dumps("".join(batch), ensure_ascii=False).encode(), expected=1)
        COUNTS["unicode_scalar_values_in_json_strings"] = scalars

    def test_raw_bytes_controls_and_escape_forms(self):
        for byte in range(256):
            self.check(b'"' + bytes([byte]) + b'"')
            self.check(b'"\\' + bytes([byte]) + b'"')
        for ch in range(32):
            self.check(('"\\u%04x"' % ch).encode(), expected=1)
            self.check(b'{"x":"' + bytes([ch]) + b'"}', expected=INVALID)
        for data in (b'"\\x20"', b'"\\0"', b'"\\v"', b'"\\u"', b'"\\u1"', b'"\\u12"',
                     b'"\\u123"', b'"\\u123g"', b'"\xc0\x80"', b'"\xed\xa0\x80"',
                     b'"\xf4\x90\x80\x80"', b'"\xe2\x82"', b'"\xff"', b'\xef\xbb\xbf{}'):
            self.check(data, expected=INVALID)
        for space in (b" ", b"\t", b"\r", b"\n"):
            self.check(space + b"[" + space + b"0" + space + b"]" + space, expected=2)
        for space in (b"\v", b"\f", b"\0", b"\xc2\xa0", b"\xe2\x80\xa8"):
            self.check(space + b"0", expected=INVALID)
        COUNTS["raw_byte_and_escape_forms"] = 512

    def test_lexical_number_grammar_without_float_conversion(self):
        numbers = (b"0", b"-0", b"0.0", b"-0.1", b"1e0", b"1E+9", b"1e-99", b"-12345.6789E-012",
                   b"1e309", b"1e-999999", b"1e" + b"9" * 512, b"9" * 6000,
                   b"0." + b"0" * 8192 + b"1", b"18446744073709551616", b"-9223372036854775809")
        for data in numbers:
            self.check(data, expected=1)
        for data in (b"+1", b"01", b"-01", b".1", b"1.", b"1e", b"1e+", b"1e-", b"-", b"--1",
                     b"0x1", b"1_000", b"NaN", b"Infinity", b"-Infinity", b"nan", b"1 2"):
            self.check(data, expected=INVALID)
        alphabet = b"-+01.eE"
        for length in range(1, 5):
            for parts in itertools.product(alphabet, repeat=length):
                self.check(bytes(parts))
        COUNTS["lexical_number_extreme_vectors"] = len(numbers)
        COUNTS["small_number_alphabet_strings"] = sum(len(alphabet) ** k for k in range(1, 5))

    def test_containers_delimiters_and_late_failure_atomicity(self):
        bad = (b"", b" ", b"[", b"{", b"]", b"}", b"[1,]", b"[,1]", b"[1 2]", b"[1,,2]",
               b'{"a":}', b'{"a" 1}', b'{"a":1,}', b'{1:2}', b"{'a':1}", b'{"a",1}',
               b'{"a":1 "b":2}', b"[truefalse]", b"[null0]", b"{}{}", b"true false",
               b"/*x*/0", b"//x\n0", b"[0]trailing", b"[0}\n", b"{[0]}")
        for data in bad:
            self.check(data, expected=INVALID)
        prefix = b'{"items":[' + b'"valid",' * 4096
        for tail in (b"]}", b"0,]}", b"0}", b'"\\uD800"]}', b'"bad\x01"]}', b'"unterminated]}'):
            self.check(prefix + tail, expected=INVALID)
        data = b'{"a":[1,2],"b":"x"}'
        count, _ = oracle(data)
        source = Buffer(data)
        for capacity in range(count * 32):
            output = Buffer(capacity, fill=0x79)
            before = output.bytes()
            self.assertEqual(self.lib.pc_json_scan(source.ptr, source.size, output.ptr, output.size), CAPACITY)
            self.assertEqual(output.bytes(), before)
            output.assert_canaries()
            COUNTS["undersized_destination_atomicity"] += 1
        source.assert_canaries()
        invalid = Buffer(b'{"a":]')
        self.assertEqual(self.lib.pc_json_scan(invalid.ptr, invalid.size, None, 0), INVALID)
        COUNTS["late_failure_atomicity"] = 6

    def test_depth_boundaries(self):
        for depth in (1, 2, 64, 127, 128):
            self.check(b"[" * depth + b"0" + b"]" * depth, expected=depth + 1)
            self.check(b'{"k":' * depth + b"0" + b"}" * depth, expected=depth * 2 + 1)
            self.check(b"[" * depth + b"]" * depth, expected=depth)
        self.check(b"[" * 129 + b"0" + b"]" * 129, expected=DEPTH)
        self.check(b'{"k":' * 129 + b"0" + b"}" * 129, expected=DEPTH)
        self.check(b"[" * 129 + b"]" * 129, expected=DEPTH)
        COUNTS["depth_boundary_documents"] = 18

    def test_random_documents_and_mutations(self):
        rng = random.Random(0x4A534F4E)
        alphabet = "abcXYZ012\"\\\n\t中文🙂é\u0000\u2028"

        def string():
            return "".join(rng.choice(alphabet) for _ in range(rng.randrange(0, 25)))

        def value(depth=0):
            kind = rng.randrange(8 if depth < 4 else 6)
            if kind == 0:
                return None
            if kind == 1:
                return bool(rng.randrange(2))
            if kind == 2:
                return rng.randrange(-(1 << 80), 1 << 80)
            if kind == 3:
                return rng.uniform(-1e100, 1e100)
            if kind in (4, 5):
                return string()
            if kind == 6:
                return [value(depth + 1) for _ in range(rng.randrange(0, 6))]
            return {string(): value(depth + 1) for _ in range(rng.randrange(0, 6))}

        for index in range(2048):
            data = json.dumps(value(), ensure_ascii=bool(index & 1), allow_nan=False,
                              separators=(",", ":") if index & 2 else None).encode()
            self.check(data)
            for mutation in range(3):
                at = rng.randrange(len(data))
                altered = bytearray(data)
                if mutation == 0:
                    altered[at] = rng.randrange(256)
                elif mutation == 1:
                    del altered[at]
                else:
                    altered[at:at] = bytes([rng.randrange(256)])
                self.check(bytes(altered))
        for _ in range(4096):
            self.check(rng.randbytes(rng.randrange(0, 129)))
        COUNTS["random_valid_documents"] = 2048
        COUNTS["random_document_mutations"] = 6144
        COUNTS["random_wire_records"] = 4096

    def test_input_and_token_extent_boundaries(self):
        self.check(b'"' + b"a" * (MAX_EXTENT - 2) + b'"', tokens=False, expected=1)
        self.check(b" " * (MAX_EXTENT - 4) + b"null", tokens=False, expected=1)
        self.check(b" " * MAX_EXTENT, tokens=False, expected=INVALID)
        data = b"[" + b"0," * 32766 + b"0]"
        self.check(data, expected=32768)
        self.check(b"[" + b"0," * 32767 + b"0]", tokens=False, expected=32769)
        data = b" [" + b"0," * 524286 + b"0]"
        self.assertEqual(len(data), MAX_EXTENT)
        self.check(data, tokens=False, expected=524288)
        COUNTS["extent_boundary_documents"] = 6

    def test_foreign_buffer_refusals(self):
        data, output = Buffer(b"null"), Buffer(64, fill=0x42)
        before = output.bytes()
        validate = self.lib.pc_json_validate
        scan = self.lib.pc_json_scan
        self.assertEqual(validate(data.ptr, MAX_EXTENT + 1), 1 << 32)
        self.assertEqual(validate(None, 1), 2 << 32)
        self.assertEqual(validate(None, 0), INVALID)
        self.assertEqual(scan(data.ptr, MAX_EXTENT + 1, output.ptr, output.size), 1 << 32)
        self.assertEqual(scan(data.ptr, data.size, output.ptr, MAX_EXTENT + 1), 1 << 32)
        self.assertEqual(scan(None, 1, output.ptr, output.size), 2 << 32)
        self.assertEqual(scan(data.ptr, data.size, None, 1), 2 << 32)
        self.assertEqual(scan(data.ptr, data.size, data.ptr, data.size), 4 << 32)
        self.assertEqual(scan(None, 0, None, 0), INVALID)
        self.assertEqual(scan(data.ptr, data.size, None, 0), CAPACITY)
        self.assertEqual(data.bytes(), b"null")
        self.assertEqual(output.bytes(), before)
        data.assert_canaries()
        output.assert_canaries()
        COUNTS["abi_refusal_and_empty_cases"] = 10


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    started = time.monotonic()
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__]))
    report = dict(schema="pipecat.hia.json-native-test.v1", status="PASS" if result.wasSuccessful() else "FAIL",
                  tests_run=result.testsRun, failure_count=len(result.failures), error_count=len(result.errors),
                  elapsed_seconds=round(time.monotonic() - started, 3), python=sys.version,
                  test_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  counts=dict(COUNTS), module=MODULE, native_execution_exercised=True,
                  lexical_numbers_only=True, provider_integration_qualified=False,
                  whole_project_rewritten=False)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({key: report[key] for key in ("status", "tests_run", "elapsed_seconds", "counts")}, sort_keys=True))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
