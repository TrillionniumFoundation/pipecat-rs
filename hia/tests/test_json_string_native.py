#!/usr/bin/env python3
"""Qualify direct-native JSON quote/unquote against Python and actual serde."""
from __future__ import annotations

import argparse
import base64
from collections import Counter
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import sys
import time
import unittest

from build_json_string_oracle import validate_profile
from native import Buffer, load_module

HERE = Path(__file__).resolve().parent
GOLDEN_PATH = HERE / "data" / "json_string_oracle.json"
INVALID, CAPACITY = 0x80000001, 0x80000002
MAX_EXTENT, U64_MAX = 1 << 20, (1 << 64) - 1
COUNTS = Counter()
MODULE, ORACLE_REPORT = {}, {}


def quote_reference(data):
    try:
        return json.dumps(data.decode("utf-8", "strict"), ensure_ascii=False).encode("utf-8", "strict")
    except (UnicodeError, ValueError):
        return None


def unquote_reference(data):
    if len(data) < 2 or data[:1] != b'"' or data[-1:] != b'"':
        return None
    try:
        value = json.loads(data.decode("utf-8", "strict"))
        return value.encode("utf-8", "strict") if isinstance(value, str) else None
    except (UnicodeError, ValueError):
        return None


def load_oracle():
    path = os.environ.get("PIPECAT_JSON_STRING_ORACLE")
    if not path:
        return None
    artifact = Path(path).resolve()
    receipt_path = artifact.parent / "json-string-oracle.build.json"
    receipt = json.loads(receipt_path.read_text())
    if receipt.get("schema") != "pipecat.hia.json-string-oracle-build.v1" or receipt.get("test_only") is not True:
        raise RuntimeError("invalid string oracle receipt")
    validate_profile(receipt["serde_profile"])
    if receipt["shared_sha256"] != hashlib.sha256(artifact.read_bytes()).hexdigest():
        raise RuntimeError("string oracle artifact hash mismatch")
    if receipt["bridge_sha256"] != hashlib.sha256((HERE / "json_string_oracle.rs").read_bytes()).hexdigest():
        raise RuntimeError("string oracle bridge hash mismatch")
    lib = C.CDLL(str(artifact))
    for symbol in ("pc_serde_json_quote", "pc_serde_json_unquote"):
        fn = getattr(lib, symbol)
        fn.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
        fn.restype = C.c_uint64
    ORACLE_REPORT.update(serde_profile=receipt["serde_profile"], bridge_sha256=receipt["bridge_sha256"],
                         artifact_sha256=receipt["shared_sha256"], rustc=receipt["rustc"],
                         receipt_sha256=hashlib.sha256(receipt_path.read_bytes()).hexdigest())
    return lib


def oracle_call(lib, operation, data, capacity=None):
    if capacity is None:
        capacity = 6 * len(data) + 2 if operation == "quote" else len(data)
    source, target = Buffer(data), Buffer(capacity, fill=0xB6)
    before = target.bytes()
    status = getattr(lib, "pc_serde_json_" + operation)(source.ptr, source.size, target.ptr, target.size)
    result = None if status >= 0x80000000 else target.bytes()[:status]
    assert source.bytes() == data
    assert target.bytes() == (before if result is None else result + before[len(result):])
    source.assert_canaries()
    target.assert_canaries()
    return status, result


def golden_inputs():
    cases = []
    for value in range(256):
        cases += [("quote", bytes([value])), ("unquote", b'"' + bytes([value]) + b'"')]
    for value in range(256):
        cases.append(("unquote", b'"\\' + bytes([value]) + b'"'))
    for point in (0, 8, 9, 10, 11, 12, 13, 31, 32, 34, 47, 92, 127, 128, 0x7FF, 0x800, 0xD7FF,
                  0xE000, 0xFFFF, 0x10000, 0x1D11E, 0x1F600, 0x2028, 0x2029, 0xFEFF, 0x10FFFF):
        value = chr(point)
        cases += [("quote", value.encode()), ("unquote", json.dumps(value, ensure_ascii=True).encode()),
                  ("unquote", json.dumps(value, ensure_ascii=False).encode())]
    for point in (0xD800, 0xDBFF, 0xDC00, 0xDFFF):
        cases.append(("unquote", ('"\\u%04x"' % point).encode()))
    cases += [("quote", b""), ("unquote", b'""'), ("unquote", b' "x"'), ("unquote", b'"x" '),
              ("unquote", b'"\\uD800\\uD800"'), ("unquote", b'"\\uD800\\u0041"'),
              ("unquote", b'"\\uDC00\\uD800"'), ("unquote", b'"\\uD800\\uDC00"'),
              ("unquote", b'"\\uDBFF\\uDFFF"'), ("unquote", b'"\\/"'),
              ("unquote", b'"a""b"'), ("unquote", b'"x\\u12xz"')]
    rng = random.Random(0x51A151)
    for _ in range(256):
        points = []
        for _ in range(rng.randrange(80)):
            point = rng.randrange(0x110000)
            if not 0xD800 <= point <= 0xDFFF:
                points.append(chr(point))
        text = "".join(points)
        cases += [("quote", text.encode()), ("unquote", json.dumps(text, ensure_ascii=True).encode()),
                  ("unquote", json.dumps(text, ensure_ascii=False).encode())]
    return list(dict.fromkeys(cases))


def write_golden(path):
    oracle = load_oracle()
    if oracle is None:
        raise RuntimeError("golden generation requires the actual pinned Rust string oracle")
    records = []
    for operation, data in golden_inputs():
        status, result = oracle_call(oracle, operation, data)
        records.append([operation, base64.b64encode(data).decode(), status,
                        None if result is None else base64.b64encode(result).decode()])
    corpus = dict(schema="pipecat.hia.json-string-golden.v1", oracle=ORACLE_REPORT, encoding="base64",
                  cases_sha256=hashlib.sha256(json.dumps(records, separators=(",", ":")).encode()).hexdigest(),
                  cases=records)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(corpus, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "GOLDEN_WRITTEN", "cases": len(records), "cases_sha256": corpus["cases_sha256"]}))


class JsonStringTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/json_string")
        cls.oracle = load_oracle()
        receipt = cls.lib.hia_receipt
        MODULE.update(module=receipt["module"], source_sha256=receipt["source_sha256"],
                      assembled_source_sha256=receipt["assembled_source_sha256"], inputs=receipt["inputs"],
                      artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"],
                      claims=receipt["artifacts"]["shared"]["claims"])

    def check(self, operation, data, capacity=None, ranges=False, expected=None):
        value = quote_reference(data) if operation == "quote" else unquote_reference(data)
        if expected is not None:
            self.assertEqual(value, expected, (operation, data[:100]))
        if capacity is None:
            capacity = min(MAX_EXTENT, len(value) + 7) if value is not None else min(MAX_EXTENT, len(data) + 16)
        want_len = INVALID if value is None else len(value)
        want = INVALID if value is None else (CAPACITY if capacity < len(value) else len(value))
        source, target = Buffer(data), Buffer(capacity, fill=0xA5)
        before = target.bytes()
        length = getattr(self.lib, "pc_json_string_" + operation + "_len")(source.ptr, source.size)
        self.assertEqual(length, want_len, (operation, data[:100]))
        status = getattr(self.lib, "pc_json_string_" + operation)(source.ptr, source.size, target.ptr, target.size)
        self.assertEqual(status, want, (operation, data[:100], capacity))
        written = value if want < 0x80000000 else None
        self.assertEqual(target.bytes(), before if written is None else written + before[len(written):])
        self.assertEqual(source.bytes(), data)
        source.assert_canaries()
        target.assert_canaries()
        COUNTS[operation + "_native_calls"] += 1
        COUNTS[operation + "_length_calls"] += 1
        if self.oracle is not None:
            actual_status, actual_bytes = oracle_call(self.oracle, operation, data, capacity)
            self.assertEqual((status, written), (actual_status, actual_bytes), (operation, data[:100], capacity))
            COUNTS["actual_serde_string_calls"] += 1
        if ranges:
            self.assertEqual(operation, "unquote")
            prefix, suffix = b"\xff\x00\xed\xa0", b"\x80\xff\x00"
            complete = prefix + data + suffix
            wrapped, output = Buffer(complete), Buffer(capacity, fill=0xA5)
            length = self.lib.pc_json_string_unquote_range_len(wrapped.ptr, wrapped.size, len(prefix), len(prefix) + len(data))
            self.assertEqual(length, want_len)
            actual = self.lib.pc_json_string_unquote_range(wrapped.ptr, wrapped.size, len(prefix), len(prefix) + len(data), output.ptr, output.size)
            self.assertEqual(actual, status)
            self.assertEqual(output.bytes(), target.bytes())
            self.assertEqual(wrapped.bytes(), complete)
            wrapped.assert_canaries()
            output.assert_canaries()
            COUNTS["unquote_range_calls"] += 1
            COUNTS["unquote_range_length_calls"] += 1
        return status, written

    def test_committed_actual_serde_golden_corpus(self):
        corpus = json.loads(GOLDEN_PATH.read_text())
        self.assertEqual(corpus["schema"], "pipecat.hia.json-string-golden.v1")
        self.assertEqual(corpus["encoding"], "base64")
        validate_profile(corpus["oracle"]["serde_profile"])
        self.assertEqual(corpus["oracle"]["bridge_sha256"], hashlib.sha256((HERE / "json_string_oracle.rs").read_bytes()).hexdigest())
        records = corpus["cases"]
        self.assertEqual(corpus["cases_sha256"], hashlib.sha256(json.dumps(records, separators=(",", ":")).encode()).hexdigest())
        self.assertEqual([(op, base64.b64decode(data, validate=True)) for op, data, _, _ in records], golden_inputs())
        for operation, encoded, status, encoded_result in records:
            data = base64.b64decode(encoded, validate=True)
            expected = None if encoded_result is None else base64.b64decode(encoded_result, validate=True)
            self.assertEqual(self.check(operation, data), (status, expected))
            COUNTS["committed_actual_serde_cases"] += 1
        MODULE["golden_corpus_sha256"] = hashlib.sha256(GOLDEN_PATH.read_bytes()).hexdigest()
        MODULE["golden_cases_sha256"] = corpus["cases_sha256"]

    def test_control_escape_spelling_and_non_ascii_preservation(self):
        controls = {8: b"\\b", 9: b"\\t", 10: b"\\n", 12: b"\\f", 13: b"\\r"}
        for value in range(32):
            wanted = b'"' + controls.get(value, ("\\u%04x" % value).encode()) + b'"'
            self.check("quote", bytes([value]), expected=wanted)
            self.check("unquote", wanted, ranges=True, expected=bytes([value]))
        for text in ('"', "\\", "/", "</script>", "\x7f\x85", "\u2028\u2029", "\ufeff", "é中😀", "\U0010ffff"):
            wire = quote_reference(text.encode())
            self.check("quote", text.encode(), expected=wire)
            self.check("unquote", wire, ranges=True, expected=text.encode())
        for wire, expected in ((b'"\\/"', b"/"), (b'"\\u000A"', b"\n"),
                               (b'"\\uD834\\uDd1E"', "𝄞".encode()), (b'"\\u0061\\u0022\\u005c"', b'a"\\')):
            self.check("unquote", wire, ranges=True, expected=expected)

    def test_all_single_bytes_and_escape_selectors(self):
        for value in range(256):
            self.check("quote", bytes([value]))
            self.check("unquote", b'"' + bytes([value]) + b'"', ranges=True)
            self.check("unquote", b'"\\' + bytes([value]) + b'"', ranges=True)
        COUNTS["single_byte_inputs"] = 256
        COUNTS["escape_selectors"] = 256

    def test_every_unicode_scalar_raw_and_escaped(self):
        chars, escaped, size, count, batches = [], [], 0, 0, 0

        def flush():
            raw = "".join(chars).encode("utf-8")
            quoted = quote_reference(raw)
            wire = ('"' + "".join(escaped) + '"').encode()
            self.check("quote", raw, expected=quoted)
            self.check("unquote", quoted, ranges=True, expected=raw)
            self.check("unquote", wire, ranges=True, expected=raw)

        for point in range(0x110000):
            if 0xD800 <= point <= 0xDFFF:
                continue
            if point < 0x10000:
                escape = "\\u%04x" % point
            else:
                scalar = point - 0x10000
                escape = "\\u%04x\\u%04x" % (0xD800 + (scalar >> 10), 0xDC00 + (scalar & 1023))
            if size + len(escape) > 60000:
                flush()
                chars, escaped, size = [], [], 0
                batches += 1
            chars.append(chr(point))
            escaped.append(escape)
            size += len(escape)
            count += 1
        if chars:
            flush()
            batches += 1
        self.assertEqual(count, 1112064)
        COUNTS["unicode_scalars_raw_and_escaped"] = count
        COUNTS["valid_surrogate_pairs"] = 1048576
        COUNTS["unicode_batches"] = batches

    def test_unpaired_surrogates_and_malformed_tokens(self):
        for point in range(0xD800, 0xE000):
            status, _ = self.check("unquote", ('"\\u%04x"' % point).encode(), ranges=True)
            self.assertEqual(status, INVALID)
        malformed = [b"", b'"', b'"abc', b'abc"', b' "x"', b'"x" ', b'"x"\n', b'"x""y"', b"null", b"[]",
                     b'"\\u"', b'"\\u0"', b'"\\u00"', b'"\\u000"', b'"\\u000x"', b'"\\U0000"',
                     b'"\\uD800\\uD800"', b'"\\uD800\\uDBFF"', b'"\\uD800\\uE000"',
                     b'"\\uD800\\n"', b'"\\uDC00\\uD800"', b'"\\uDBFF \\uDC00"', b'"\\uD800\\uDC0x"',
                     b'"\xed\xa0\x80"', b'"\xf4\x90\x80\x80"', b'"\xc0\x80"', b'"\xe2\x82"',
                     b'"a\nb"', b'"a\x00b"', b'"a\tb"', b'"a\\v"', b'"a\\0"']
        for data in malformed:
            status, _ = self.check("unquote", data, ranges=True)
            self.assertEqual(status, INVALID)
        sample = b'"a\\uD834\\uDD1E\xf0\x9f\x98\x80\\n\\u0000z"'
        for stop in range(len(sample)):
            self.assertEqual(self.check("unquote", sample[:stop], ranges=True)[0], INVALID)
        COUNTS["unpaired_surrogate_records"] = 2048
        COUNTS["malformed_string_records"] = len(malformed) + len(sample)

    def test_random_strings_and_wire_bytes(self):
        rng = random.Random(0x51A1DE)
        pool = list(range(128)) + [0x7FF, 0x800, 0xD7FF, 0xE000, 0xFFFF, 0x10000, 0x2028, 0x2029, 0x10FFFF]
        for case in range(2048):
            text = "".join(chr(rng.choice(pool) if rng.randrange(3) else rng.randrange(0xD800))
                           for _ in range(rng.randrange(200)))
            raw = text.encode()
            self.check("quote", raw)
            wire = json.dumps(text, ensure_ascii=bool(case % 2)).encode()
            if case % 3 == 0:
                wire = wire.replace(b"/", b"\\/")
            self.check("unquote", wire, ranges=case % 16 == 0, expected=raw)
        for case in range(2048):
            data = bytes(rng.randrange(256) for _ in range(rng.randrange(64)))
            self.check("quote", data)
            self.check("unquote", b'"' + data + b'"', ranges=case % 32 == 0)
        COUNTS["random_scalar_strings"] = 2048
        COUNTS["random_wire_records"] = 2048

    def test_capacity_and_late_failure_atomicity(self):
        raw_values = [b"", b"hello", b'"\\/\x00\x08\x09\x0a\x0b\x0c\x0d\x1f', "é中😀".encode(), b"a" * 64]
        wires = [quote_reference(value) for value in raw_values]
        wires += [b'"\\uD834\\uDD1E\\u0000\\nabc"', b'"\\u0061\\u0062\\u0063"']
        for operation, inputs in (("quote", raw_values), ("unquote", wires)):
            for data in inputs:
                expected = quote_reference(data) if operation == "quote" else unquote_reference(data)
                for capacity in range(len(expected)):
                    self.assertEqual(self.check(operation, data, capacity, ranges=operation == "unquote")[0], CAPACITY)
                    COUNTS["insufficient_capacity_controls"] += 1
                self.check(operation, data, len(expected), ranges=operation == "unquote")
                COUNTS["exact_capacity_controls"] += 1
        quote_bad = [b"a" * 65530 + b"\xff", b"a" * 65530 + b"\xed\xa0\x80", b"a" * 65530 + b"\xe2\x82"]
        unquote_bad = [b'"' + b"a" * 65530 + tail for tail in
                       (b'\\uD800"', b'\\uD800\\u0000"', b'\\u123x"', b'\xff"', b'\x00"', b'" x')]
        for operation, inputs in (("quote", quote_bad), ("unquote", unquote_bad)):
            for data in inputs:
                for capacity in (0, 1, 65536):
                    self.assertEqual(self.check(operation, data, capacity, ranges=operation == "unquote")[0], INVALID)
                    COUNTS["late_invalid_atomicity_controls"] += 1

    def test_range_bounds_and_buffer_refusals(self):
        value = b'"\\uD834\\uDD1E\xc3\xa9"'
        prefix, suffix = b"\xff\x00", b"\x80\x00"
        source = Buffer(prefix + value + suffix)
        target = Buffer(64, fill=0x3C)
        before = target.bytes()
        length = self.lib.pc_json_string_unquote_range_len
        decode = self.lib.pc_json_string_unquote_range
        start, stop = len(prefix), len(prefix) + len(value)
        self.assertEqual(length(source.ptr, source.size, start, stop), 6)
        for begin, end in ((start + 1, stop), (start, stop - 1), (start, stop - 2), (0, stop), (start, source.size),
                           (stop, start), (0, source.size + 1), (U64_MAX, U64_MAX), (0, U64_MAX)):
            self.assertEqual(length(source.ptr, source.size, begin, end), INVALID)
            self.assertEqual(decode(source.ptr, source.size, begin, end, target.ptr, target.size), INVALID)
            self.assertEqual(target.bytes(), before)
            COUNTS["range_bounds_controls"] += 1
        for name in ("quote_len", "unquote_len"):
            fn = getattr(self.lib, "pc_json_string_" + name)
            self.assertEqual(fn(source.ptr, MAX_EXTENT + 1), 1 << 32)
            self.assertEqual(fn(None, 1), 2 << 32)
            self.assertEqual(fn(U64_MAX, 2), 3 << 32)
        for name in ("quote", "unquote"):
            fn = getattr(self.lib, "pc_json_string_" + name)
            self.assertEqual(fn(source.ptr, MAX_EXTENT + 1, target.ptr, target.size), 1 << 32)
            self.assertEqual(fn(source.ptr, source.size, target.ptr, MAX_EXTENT + 1), 1 << 32)
            self.assertEqual(fn(None, 1, target.ptr, target.size), 2 << 32)
            self.assertEqual(fn(source.ptr, source.size, None, 1), 2 << 32)
            self.assertEqual(fn(U64_MAX, 2, target.ptr, target.size), 3 << 32)
            self.assertEqual(fn(source.ptr, source.size, U64_MAX, 2), 3 << 32)
            self.assertEqual(fn(source.ptr, source.size, source.ptr, source.size), 4 << 32)
        self.assertEqual(length(source.ptr, MAX_EXTENT + 1, 0, 0), 1 << 32)
        self.assertEqual(length(None, 1, 0, 0), 2 << 32)
        self.assertEqual(length(U64_MAX, 2, 0, 0), 3 << 32)
        self.assertEqual(decode(source.ptr, MAX_EXTENT + 1, 0, 0, target.ptr, target.size), 1 << 32)
        self.assertEqual(decode(source.ptr, source.size, start, stop, target.ptr, MAX_EXTENT + 1), 1 << 32)
        self.assertEqual(decode(None, 1, 0, 0, target.ptr, target.size), 2 << 32)
        self.assertEqual(decode(source.ptr, source.size, start, stop, None, 1), 2 << 32)
        self.assertEqual(decode(U64_MAX, 2, 0, 0, target.ptr, target.size), 3 << 32)
        self.assertEqual(decode(source.ptr, source.size, start, stop, U64_MAX, 2), 3 << 32)
        self.assertEqual(decode(source.ptr, source.size, start, stop, source.ptr, source.size), 4 << 32)
        self.assertEqual(target.bytes(), before)
        self.assertEqual(source.bytes(), prefix + value + suffix)
        target.assert_canaries()
        source.assert_canaries()
        COUNTS["foreign_buffer_refusals"] = 30

    def test_empty_and_null_zero_length_buffers(self):
        empty_string, quotes = Buffer(b'""'), Buffer(2, fill=0x12)
        self.assertEqual(self.lib.pc_json_string_quote_len(None, 0), 2)
        self.assertEqual(self.lib.pc_json_string_quote(None, 0, quotes.ptr, quotes.size), 2)
        self.assertEqual(quotes.bytes(), b'""')
        self.assertEqual(self.lib.pc_json_string_quote(None, 0, None, 0), CAPACITY)
        self.assertEqual(self.lib.pc_json_string_unquote_len(None, 0), INVALID)
        self.assertEqual(self.lib.pc_json_string_unquote(None, 0, None, 0), INVALID)
        self.assertEqual(self.lib.pc_json_string_unquote(empty_string.ptr, empty_string.size, None, 0), 0)
        self.assertEqual(self.lib.pc_json_string_unquote_range_len(None, 0, 0, 0), INVALID)
        self.assertEqual(self.lib.pc_json_string_unquote_range(None, 0, 0, 0, None, 0), INVALID)
        self.assertEqual(self.lib.pc_json_string_unquote_range(empty_string.ptr, empty_string.size, 0, 2, None, 0), 0)
        empty_string.assert_canaries()
        quotes.assert_canaries()
        COUNTS["empty_null_controls"] = 9

    def test_one_mib_extent_and_expansion_boundaries(self):
        self.check("quote", b"a" * (MAX_EXTENT - 2), MAX_EXTENT)
        self.check("quote", b"a" * MAX_EXTENT, MAX_EXTENT)
        self.check("quote", b"\x00" * MAX_EXTENT, MAX_EXTENT)
        self.check("unquote", b'"' + b"a" * (MAX_EXTENT - 2) + b'"', MAX_EXTENT)
        zeros = b"\x00" * ((MAX_EXTENT - 2) // 6) + b"aa"
        encoded = quote_reference(zeros)
        self.assertEqual(len(encoded), MAX_EXTENT)
        self.check("quote", zeros, MAX_EXTENT, expected=encoded)
        self.check("unquote", encoded, len(zeros), expected=zeros)
        paired = b'"' + b"\\uD800\\uDC00" * ((MAX_EXTENT - 2) // 12) + b'aa"'
        self.assertEqual(len(paired), MAX_EXTENT)
        self.check("unquote", paired, MAX_EXTENT)
        self.check("quote", b"a" * (MAX_EXTENT - 1) + b"\xff", MAX_EXTENT)
        COUNTS["one_mib_controls"] = 8


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--oracle", type=Path)
    parser.add_argument("--require-oracle", action="store_true")
    parser.add_argument("--write-golden", type=Path)
    args = parser.parse_args()
    if args.oracle:
        os.environ["PIPECAT_JSON_STRING_ORACLE"] = str(args.oracle.resolve())
    if (args.require_oracle or args.write_golden) and not os.environ.get("PIPECAT_JSON_STRING_ORACLE"):
        parser.error("this mode requires --oracle or PIPECAT_JSON_STRING_ORACLE")
    if args.write_golden:
        write_golden(args.write_golden)
        return 0
    started = time.monotonic()
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__]))
    report = dict(schema="pipecat.hia.json-string-native-test.v1", status="PASS" if result.wasSuccessful() else "FAIL",
                  tests_run=result.testsRun, skipped_count=len(result.skipped), failure_count=len(result.failures),
                  error_count=len(result.errors), elapsed_seconds=round(time.monotonic() - started, 3),
                  counts=dict(COUNTS), module=MODULE, rust_oracle=ORACLE_REPORT,
                  test_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  native_execution_exercised=bool(COUNTS["quote_native_calls"] + COUNTS["unquote_native_calls"]),
                  actual_serde_string_exercised=bool(COUNTS["actual_serde_string_calls"]),
                  committed_actual_serde_cases_exercised=bool(COUNTS["committed_actual_serde_cases"]),
                  numeric_conversion_implemented=False, provider_integration_qualified=False, whole_project_rewritten=False)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({key: report[key] for key in ("status", "tests_run", "skipped_count", "elapsed_seconds", "counts")}, sort_keys=True))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
