#!/usr/bin/env python3
"""Qualify native JSON Value admission against exact arithmetic and pinned serde."""
from __future__ import annotations

import argparse
import base64
from collections import Counter
import ctypes as C
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import random
import re
import sys
import time
import unittest

from build_serde_json_oracle import PINS
from native import Buffer, load_module
from test_json_native import NumberLexeme, ObjectPairs, reject_constant


INVALID, DEPTH, RANGE = 0x80000001, 0x80000003, 0x80000004
MAX_EXTENT, U64_MAX = 1 << 20, (1 << 64) - 1
OVERFLOW_MIDPOINT = (1 << 1024) - (1 << 970)
COUNTS = Counter()
MODULE = {}
RUST_ORACLE = {}
HERE = Path(__file__).resolve().parent
GOLDEN_PATH = HERE / "data" / "serde_json_value_oracle.json"
NUMBER = re.compile(r"-?(0|[1-9][0-9]*)(?:\.([0-9]+))?(?:[eE]([+-]?)([0-9]+))?\Z")
DECODER = json.JSONDecoder(parse_int=NumberLexeme, parse_float=NumberLexeme,
                           parse_constant=reject_constant, object_pairs_hook=ObjectPairs)


def round_integer_to_binary64(value):
    """Exact integer value of correctly rounded binary64 for a nonnegative int."""
    shift = max(0, value.bit_length() - 53)
    rounded, remainder = divmod(value, 1 << shift)
    if shift:
        halfway = 1 << (shift - 1)
        if remainder > halfway or (remainder == halfway and rounded & 1):
            rounded += 1
    return rounded << shift


@lru_cache(maxsize=20)
def rounded_power(exponent):
    return round_integer_to_binary64(10 ** exponent)


def finite_parts(significand, exponent):
    if significand == 0 or exponent < 289:
        return True
    if exponent > 308:
        return False
    return round_integer_to_binary64(significand) * rounded_power(exponent) < OVERFLOW_MIDPOINT


@lru_cache(maxsize=20)
def threshold(exponent):
    low, high = 0, U64_MAX
    while low < high:
        middle = (low + high + 1) // 2
        if finite_parts(middle, exponent):
            low = middle
        else:
            high = middle - 1
    return low


def number_finite(lexeme):
    """Source-derived admission model using exact arithmetic and digit prefixes.

    This reference does not call HIA or host float conversion. The separately
    built, actual upstream Value parser supplies an independent oracle.
    """
    match = NUMBER.fullmatch(lexeme)
    if not match:
        raise ValueError("invalid number")
    integer, fraction, sign, digits = match.groups()
    prefix_length = min(20, len(integer))
    while int(integer[:prefix_length]) > U64_MAX:
        prefix_length -= 1
    significand = int(integer[:prefix_length])
    exponent = len(integer) - prefix_length
    if fraction:
        for char in fraction:
            candidate = significand * 10 + ord(char) - 48
            if candidate > U64_MAX:
                break
            significand = candidate
            exponent -= 1
    if digits is not None:
        magnitude_text = digits.lstrip("0") or "0"
        if len(magnitude_text) > 10 or (len(magnitude_text) == 10 and magnitude_text > "2147483647"):
            return significand == 0 or sign == "-"
        magnitude = int(magnitude_text)
        exponent += -magnitude if sign == "-" else magnitude
        exponent = min((1 << 31) - 1, max(-(1 << 31), exponent))
    return finite_parts(significand, exponent)


class AdmissionError(ValueError):
    def __init__(self, status):
        self.status = status


def tree_count(value, depth=0):
    if isinstance(value, NumberLexeme):
        if not number_finite(value):
            raise AdmissionError(RANGE)
        return 1
    if isinstance(value, ObjectPairs):
        if depth >= 127:
            raise AdmissionError(DEPTH)
        return 1 + sum(tree_count(key, depth + 1) + tree_count(child, depth + 1) for key, child in value)
    if isinstance(value, list):
        if depth >= 127:
            raise AdmissionError(DEPTH)
        return 1 + sum(tree_count(child, depth + 1) for child in value)
    if isinstance(value, str) and any(0xD800 <= ord(char) <= 0xDFFF for char in value):
        raise AdmissionError(INVALID)
    return 1


def reference(data):
    try:
        return tree_count(DECODER.decode(data.decode("utf-8", "strict")))
    except AdmissionError as error:
        return error.status
    except (UnicodeError, ValueError, RecursionError):
        return INVALID


def validate_oracle_pins(metadata):
    for name, pin in PINS.items():
        for field in ("version", "commit", "features", "dependencies"):
            if metadata.get("crates", {}).get(name, {}).get(field) != pin[field]:
                raise RuntimeError("serde oracle source/feature pin mismatch: " + name + " " + field)
    if (metadata.get("default_std_profile") is not True or metadata.get("float_roundtrip") is not False
            or metadata.get("arbitrary_precision") is not False):
        raise RuntimeError("serde oracle profile mismatch")
    if metadata.get("bridge_sha256") != hashlib.sha256((HERE / "serde_json_oracle.rs").read_bytes()).hexdigest():
        raise RuntimeError("serde oracle bridge hash mismatch")


def load_rust_oracle():
    path = os.environ.get("PIPECAT_SERDE_JSON_ORACLE")
    if not path:
        return None
    path = Path(path).resolve()
    receipt_path = path.parent / "serde-json-oracle.build.json"
    receipt = json.loads(receipt_path.read_text())
    if receipt.get("schema") != "pipecat.hia.serde-oracle-build.v1" or not receipt.get("test_only"):
        raise RuntimeError("invalid test oracle receipt")
    if receipt.get("shared_sha256") != hashlib.sha256(path.read_bytes()).hexdigest():
        raise RuntimeError("serde oracle artifact hash mismatch")
    validate_oracle_pins(receipt)
    lib = C.CDLL(str(path))
    fn = lib.pc_serde_json_accept
    fn.argtypes = [C.c_char_p, C.c_size_t]
    fn.restype = C.c_uint32
    RUST_ORACLE.update(artifact_sha256=receipt["shared_sha256"],
                       receipt_sha256=hashlib.sha256(receipt_path.read_bytes()).hexdigest(),
                       rustc=receipt["rustc"], bridge_sha256=receipt["bridge_sha256"],
                       default_std_profile=True, float_roundtrip=False, arbitrary_precision=False,
                       crates={name: {key: crate[key] for key in ("version", "commit", "features", "dependencies")}
                               for name, crate in receipt["crates"].items()})
    return fn


def golden_cases():
    """Deterministic inputs; only actual serde execution assigns golden outputs."""
    values = []
    for exponent in range(289, 309):
        bound = threshold(exponent)
        for offset in (-4096, -2048, -1024, -16, -2, -1, 0, 1, 2, 16, 1024, 2048, 4096):
            value = max(0, min(U64_MAX, bound + offset))
            values += [f"{value}e{exponent}".encode(), f"-{value}E+{exponent}".encode()]
    for prefix in ("1844674407370955161", "18446744073709551619", "18446744073709551615", "18446744073709551616"):
        for fraction in ("0", "5", "6", "9", "0000000000000001", "98765432109876543210987654321"):
            for exponent in (288, 289, 290, 291, 292):
                values.append(f"{prefix}.{fraction}e{exponent}".encode())
    for base in ("0", "-0", "1", "-1", "0.0000000000000000000001", "1" + "0" * 320):
        for exponent in ("2147483647", "2147483648", "999999999999999999999999", "000000308"):
            for sign in ("+", "-"):
                values.append((base + "e" + sign + exponent).encode())
    rng = random.Random(0xC02F151)
    for case in range(1024):
        size = rng.randrange(1, 160)
        integer = str(rng.randrange(1, 10)) + "".join(rng.choice("0123456789") for _ in range(size - 1))
        position = rng.randrange(1, len(integer) + 1)
        number = integer[:position] + "." + (integer[position:] or "0")
        number = rng.choice(("", "-")) + number + "e" + rng.choice(("", "+", "-")) + str(rng.randrange(0, 500))
        data = number.encode()
        if case % 4 == 0:
            data = b'{"n":' + data + b',"n":0}'
        values.append(data)
    for depth in (126, 127, 128, 129):
        values += [b"[" * depth + b"0" + b"]" * depth, b'{"a":' * depth + b"0" + b"}" * depth]
    values += [b"1.7976931348623157e308", b"1.7976931348623158e308", b"0", b"-0", b"NaN", b"Infinity",
               b'"\\uD800"', b'"\\uDC00"', b'"\\uD834\\uDD1E"', b'"\xf0\x9f\x98\x80"', b'"\xed\xa0\x80"',
               b'"1e9999"', b'{"1e9999":true}', b'{"x":1e9999,"x":0}', b"", b"01", b"1.", b"1e+", b"0\x00"]
    return list(dict.fromkeys(values))


def write_golden(path):
    oracle = load_rust_oracle()
    if oracle is None:
        raise RuntimeError("golden generation requires --oracle or PIPECAT_SERDE_JSON_ORACLE")
    cases = [[int(oracle(data, len(data))), base64.b64encode(data).decode("ascii")] for data in golden_cases()]
    corpus = dict(schema="pipecat.hia.serde-json-value-golden.v1", oracle=RUST_ORACLE,
                  encoding="base64", status_codes={"0": "accepted", "1": "syntax", "3": "depth", "4": "number range"},
                  cases_sha256=hashlib.sha256(json.dumps(cases, separators=(",", ":")).encode()).hexdigest(), cases=cases)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(corpus, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "GOLDEN_WRITTEN", "cases": len(cases), "path": str(path), "cases_sha256": corpus["cases_sha256"]}))


class JsonValueTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/json_value")
        cls.rust = staticmethod(load_rust_oracle())
        receipt = cls.lib.hia_receipt
        MODULE.update(module=receipt["module"], source_sha256=receipt["source_sha256"],
                      assembled_source_sha256=receipt["assembled_source_sha256"],
                      inputs=receipt["inputs"], artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"],
                      claims=receipt["artifacts"]["shared"]["claims"])

    def check(self, data, expected=None, ranges=False):
        want = reference(data)
        if expected is not None:
            self.assertEqual(want, expected, data[:100])
        source = Buffer(data)
        actual = self.lib.pc_json_value_validate(source.ptr, source.size)
        self.assertEqual(actual >> 32, 0, data[:100])
        self.assertEqual(actual < 0x80000000, want < 0x80000000, data[:160])
        if want < 0x80000000 or expected is not None:
            self.assertEqual(actual, want, data[:160])
        self.assertEqual(source.bytes(), data)
        source.assert_canaries()
        COUNTS["whole_native_calls"] += 1
        if self.rust is not None:
            rust_status = self.rust(data, len(data))
            self.assertEqual(actual < 0x80000000, rust_status == 0, (data[:160], actual, rust_status))
            COUNTS["actual_serde_value_calls"] += 1
        if ranges:
            prefix, suffix = b"\xff\x00\xc2", b"\x80\x00\xff"
            original = prefix + data + suffix
            wrapped = Buffer(original)
            answer = self.lib.pc_json_value_validate_range(wrapped.ptr, wrapped.size, len(prefix), len(prefix) + len(data))
            self.assertEqual(answer, actual, data[:160])
            self.assertEqual(wrapped.bytes(), original)
            wrapped.assert_canaries()
            COUNTS["range_native_calls"] += 1
        return actual

    def test_committed_actual_serde_golden_corpus(self):
        corpus = json.loads(GOLDEN_PATH.read_text())
        self.assertEqual(corpus["schema"], "pipecat.hia.serde-json-value-golden.v1")
        self.assertEqual(corpus["encoding"], "base64")
        validate_oracle_pins(corpus["oracle"])
        cases = corpus["cases"]
        self.assertEqual(hashlib.sha256(json.dumps(cases, separators=(",", ":")).encode()).hexdigest(), corpus["cases_sha256"])
        self.assertEqual([base64.b64decode(record[1], validate=True) for record in cases], golden_cases())
        for status, encoded in cases:
            self.assertIn(status, (0, 1, 3, 4))
            data = base64.b64decode(encoded, validate=True)
            actual = self.check(data)
            self.assertEqual(actual < 0x80000000, status == 0, data[:160])
            COUNTS["committed_actual_serde_cases"] += 1
        MODULE["golden_corpus_sha256"] = hashlib.sha256(GOLDEN_PATH.read_bytes()).hexdigest()
        MODULE["golden_cases_sha256"] = corpus["cases_sha256"]

    def test_known_serde_admission_examples(self):
        accepted = ["0", "-0", "0.0", "-0.0", "18446744073709551615", "18446744073709551616",
                    "-18446744073709551616", "1e308", "1.7976931348623157e308",
                    "17976931348623156224e289", "1797693134862315648e290",
                    "0e2147483648", "-0e99999999999999999999999", "1e-2147483648",
                    "1e-999999999999999999999999", "0.00000000000000000000000001e+327"]
        rejected = ["1e309", "1e9999", "-1e9999", "1.7976931348623158e308", "1.7976931348623159e308",
                    "17976931348623156225e289", "1797693134862315649e290", "1e2147483648", "1e2147483647"]
        for value in accepted:
            self.check(value.encode(), expected=1, ranges=True)
        for value in rejected:
            self.check(value.encode(), expected=RANGE, ranges=True)
        COUNTS["known_numeric_examples"] = len(accepted) + len(rejected)

    def test_all_twenty_overflow_thresholds(self):
        for exponent in range(289, 309):
            bound = threshold(exponent)
            radius = 4096 if exponent < 293 else 16
            values = range(max(0, bound - radius), min(U64_MAX, bound + radius) + 1)
            for significand in values:
                want = int(finite_parts(significand, exponent))
                self.assertEqual(self.lib.pc_json_value_parts_finite(significand, exponent), want)
                self.check((str(significand) + "e" + str(exponent)).encode())
                COUNTS["threshold_neighbors"] += 1
            for significand in (bound, bound + 1):
                for spelling in ("{}E+{}", "-{}e{}", "{}e000{}"):
                    self.check(spelling.format(significand, exponent).encode(), ranges=True)
        COUNTS["exact_overflow_thresholds"] = 20

    def test_scalar_parts_full_domain_samples(self):
        rng = random.Random(0x5E2DE151)
        exponents = [-(1 << 63), -(1 << 31), -99999, -309, -1, 0, 1, 288, 289, 290,
                     291, 292, 300, 307, 308, 309, 2147483647, (1 << 63) - 1]
        values = [0, 1, 2, 17, 18, U64_MAX, U64_MAX - 1]
        values += [max(0, (1 << power) + offset) for power in range(53, 64) for offset in (-2049, -1, 0, 1, 2049)]
        for exponent in exponents:
            for value in values:
                self.assertEqual(self.lib.pc_json_value_parts_finite(value, exponent), int(finite_parts(value, exponent)))
                COUNTS["scalar_parts_calls"] += 1
        for _ in range(12000):
            exponent, value = rng.randint(280, 315), rng.getrandbits(64)
            self.assertEqual(self.lib.pc_json_value_parts_finite(value, exponent), int(finite_parts(value, exponent)))
            COUNTS["scalar_parts_calls"] += 1

    def test_significand_truncation_and_decimal_restart(self):
        prefixes = [str(U64_MAX // 10 + offset) for offset in range(-4, 5)]
        prefixes += [str(U64_MAX + offset) for offset in range(-4, 5)]
        for prefix in prefixes:
            for tail in ("", "5", "6", "9", "0123456789", "9" * 40):
                for fraction in ("0", "5", "9", "0000000000000000000001", "123456789012345678901234567890"):
                    for exponent in (288, 289, 290, 291, 310 - len(tail)):
                        value = prefix + tail + "." + fraction + "e" + str(exponent)
                        self.check(value.encode())
                        COUNTS["truncation_decimal_controls"] += 1
        for digit in "0123456789":
            self.check(("18446744073709551619." + digit + "e290").encode(), ranges=True)

    def test_exponent_i32_overflow_and_saturation(self):
        exponents = ["2147483646", "2147483647", "2147483648", "2147483649", "9999999999",
                     "0000002147483647", "0000002147483648", "0" * 300 + "308", "9" * 1000]
        bases = ["0", "-0", "0.0000", "1", "-1", "0." + "0" * 400 + "1", "1" + "0" * 400]
        for value in bases:
            for exponent in exponents:
                for sign in ("", "+", "-"):
                    self.check((value + "e" + sign + exponent).encode(), ranges=True)
                    COUNTS["exponent_overflow_controls"] += 1

    def test_embedded_values_and_numeric_strings(self):
        records = [b'"1e9999"', b'{"1e9999":true}', b'["-1e9999",1e308]',
                   b'{"x":1e9999,"x":0}', b'{"x":0,"x":1e9999}', b'{"x":0,"x":1}',
                   b'[true,false,null,{"utf8":"\xf0\x9f\x98\x80","escape":"\\uD834\\uDD1E"}]',
                   b' {"a":[1,2,{"n":-0e999999999999999}]} ',
                   b'{"quote":"\\\"1e9999\\\"","slash":"\\\\1e9999"}']
        for record in records:
            self.check(record, ranges=True)
        for exponent in range(285, 315):
            number = ("17976931348623157e" + str(exponent)).encode()
            for wrapper in ((b"[", b"]"), (b'{"a":[null,', b'],"b":"99e9999"}')):
                self.check(wrapper[0] + number + wrapper[1], ranges=True)
                COUNTS["nested_numeric_documents"] += 1

    def test_random_number_documents(self):
        rng = random.Random(0x151B64)
        for case in range(10000):
            length = rng.randint(1, 400)
            integer = str(rng.randint(1, 9)) + "".join(rng.choice("0123456789") for _ in range(length - 1))
            if rng.randrange(8) == 0:
                integer = "0"
            fraction = ""
            if rng.randrange(3):
                fraction = "." + "".join(rng.choice("0123456789") for _ in range(rng.randint(1, 100)))
            exponent = ""
            if rng.randrange(4):
                value = rng.choice([rng.randint(0, 450), rng.randint(2147483643, 2147483651), 10 ** 30])
                exponent = rng.choice(("e", "E")) + rng.choice(("", "+", "-")) + str(value)
            data = (rng.choice(("", "-")) + integer + fraction + exponent).encode()
            if case % 3 == 0:
                data = b'{"n":[' + data + b'],"dup":0,"dup":"1e9999"}'
            self.check(data, ranges=case % 50 == 0)
        COUNTS["random_numeric_documents"] = 10000

    def test_strict_json_and_default_recursion_boundary(self):
        malformed = [b"", b" ", b"NaN", b"Infinity", b"-Infinity", b"+1", b"01", b"1.", b".1", b"1e",
                     b"1e+", b"1e-", b"[1,]", b'{"x":1,}', b'"\\uD800"', b'"\\uDC00"',
                     b'"\\uD800\\u0041"', b'"\xed\xa0\x80"', b"\xef\xbb\xbf0", b"0\x00", b"\xff"]
        for data in malformed:
            self.check(data, expected=INVALID, ranges=True)
        for depth in (0, 1, 125, 126, 127, 128, 129):
            for left, right in ((b"[", b"]"), (b'{"a":', b"}")):
                data = left * depth + b"0" + right * depth
                expected = DEPTH if depth >= 128 else (depth + 1 if left == b"[" else 2 * depth + 1)
                self.check(data, expected=expected, ranges=True)
        for codepoint in (0, 1, 8, 9, 10, 31, 32, 0x7F, 0x80, 0x7FF, 0x800, 0xD7FF, 0xE000, 0xFFFF, 0x10000, 0x10FFFF):
            for escaped in (True, False):
                self.check(json.dumps(chr(codepoint), ensure_ascii=escaped).encode(), expected=1, ranges=True)
        rng = random.Random(0xBAD151)
        for _ in range(2048):
            self.check(bytes(rng.randrange(256) for _ in range(rng.randrange(60))))
        COUNTS["random_wire_records"] = 2048

    def test_ranges_and_foreign_buffer_refusals(self):
        original = b'\xfftrue\x00{"n":1e9999}\xff'
        source = Buffer(original)
        fn = self.lib.pc_json_value_validate_range
        for start, stop, expected in ((1, 5, 1), (6, 18, RANGE), (0, 5, INVALID), (1, 4, INVALID),
                                      (1, 6, INVALID), (6, 6, INVALID), (10, 9, INVALID),
                                      (0, len(original) + 1, INVALID), (U64_MAX, U64_MAX, INVALID),
                                      (0, U64_MAX, INVALID)):
            self.assertEqual(fn(source.ptr, source.size, start, stop), expected)
            COUNTS["range_boundary_controls"] += 1
        self.assertEqual(fn(source.ptr, MAX_EXTENT + 1, 0, 0), 1 << 32)
        self.assertEqual(fn(None, 1, 0, 0), 2 << 32)
        self.assertEqual(fn(None, 0, 0, 0), INVALID)
        self.assertEqual(fn(U64_MAX, 2, 0, 0), 3 << 32)
        whole = self.lib.pc_json_value_validate
        self.assertEqual(whole(source.ptr, MAX_EXTENT + 1), 1 << 32)
        self.assertEqual(whole(None, 1), 2 << 32)
        self.assertEqual(whole(None, 0), INVALID)
        self.assertEqual(whole(U64_MAX, 2), 3 << 32)
        self.assertEqual(source.bytes(), original)
        source.assert_canaries()
        COUNTS["abi_refusal_and_empty_controls"] = 8

    def test_one_mib_admission_boundaries(self):
        records = [(b"1" + b"0" * (MAX_EXTENT - 1), RANGE),
                   (b"0e" + b"9" * (MAX_EXTENT - 2), 1),
                   (b"1e-" + b"9" * (MAX_EXTENT - 3), 1),
                   (b"0." + b"0" * (MAX_EXTENT - 3) + b"1", 1),
                   (b" " * (MAX_EXTENT - 4) + b"null", 1)]
        for data, expected in records:
            self.assertEqual(len(data), MAX_EXTENT)
            self.check(data, expected=expected)
        source = Buffer(b"\xff" * (MAX_EXTENT - 4) + b"null")
        self.assertEqual(self.lib.pc_json_value_validate_range(source.ptr, source.size, MAX_EXTENT - 4, MAX_EXTENT), 1)
        source.assert_canaries()
        COUNTS["one_mib_documents"] = len(records) + 1


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--oracle", type=Path)
    parser.add_argument("--require-oracle", action="store_true")
    parser.add_argument("--write-golden", type=Path, help="regenerate fixture from the actual pinned Rust oracle, without invoking HIA")
    args = parser.parse_args()
    if args.oracle:
        os.environ["PIPECAT_SERDE_JSON_ORACLE"] = str(args.oracle.resolve())
    if (args.require_oracle or args.write_golden) and not os.environ.get("PIPECAT_SERDE_JSON_ORACLE"):
        parser.error("this mode requires --oracle or PIPECAT_SERDE_JSON_ORACLE")
    if args.write_golden:
        write_golden(args.write_golden)
        return 0
    started = time.monotonic()
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__]))
    report = dict(schema="pipecat.hia.json-value-native-test.v1", status="PASS" if result.wasSuccessful() else "FAIL",
                  tests_run=result.testsRun, skipped_count=len(result.skipped), failure_count=len(result.failures),
                  error_count=len(result.errors), elapsed_seconds=round(time.monotonic() - started, 3),
                  test_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  counts=dict(COUNTS), module=MODULE, rust_oracle=RUST_ORACLE,
                  actual_serde_value_exercised=bool(COUNTS["actual_serde_value_calls"]),
                  committed_actual_serde_cases_exercised=bool(COUNTS["committed_actual_serde_cases"]),
                  native_execution_exercised=bool(COUNTS["whole_native_calls"]),
                  numeric_conversion_implemented=False, provider_integration_qualified=False,
                  whole_project_rewritten=False)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({key: report[key] for key in ("status", "tests_run", "skipped_count", "elapsed_seconds", "counts")}, sort_keys=True))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
