#!/usr/bin/env python3
"""Qualify native object/array access and serde Value integer extraction."""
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
import re
import struct
import sys
import time
import unittest

from build_json_string_oracle import validate_profile
from native import Buffer, load_module
from test_json_native import descriptor_oracle
from test_json_value_native import reference as admission_reference

HERE = Path(__file__).resolve().parent
GOLDEN_PATH = HERE / "data" / "json_access_oracle.json"
INVALID, CAPACITY, DEPTH, RANGE, MISSING, TYPE = range(0x80000001, 0x80000007)
ADMISSION_ERRORS = (INVALID, DEPTH, RANGE)
MAX_EXTENT, U64_MAX = 1 << 20, (1 << 64) - 1
NAMES = ("object_get", "array_get", "as_u64", "as_i64")
COUNTS = Counter()
MODULE, ORACLE_REPORT = {}, {}
INTEGER = re.compile(rb"-?(0|[1-9][0-9]*)\Z")


def metadata_reference(operation, data, key=b"", index=0, offset=0):
    admitted = admission_reference(data)
    if admitted >= 0x80000000:
        return admitted, None
    if operation == 0:
        try:
            key_text = key.decode("utf-8", "strict")
        except UnicodeError:
            return INVALID, None
    records = descriptor_oracle(data.decode("utf-8", "strict"))
    kind, begin, length, _ = records[0]
    bits = 0
    if operation == 0:
        if kind != 1:
            return TYPE, None
        selected = None
        matches = 0
        for position, record in enumerate(records):
            field_kind, start, size, parent = record
            if parent == 0 and field_kind == 8:
                decoded = json.loads(data[start:start + size].decode("utf-8"))
                if decoded == key_text:
                    matches += 1
                    selected = records[position + 1]
        if selected is None:
            return MISSING, None
        kind, begin, length, _ = selected
        bits = matches
    elif operation == 1:
        if kind != 2:
            return TYPE, None
        children = [record for record in records if record[3] == 0 and record[0] != 8]
        if index >= len(children):
            return MISSING, None
        kind, begin, length, _ = children[index]
    else:
        if kind != 4:
            return TYPE, None
        lexeme = data[begin:begin + length]
        if not INTEGER.fullmatch(lexeme) or lexeme == b"-0":
            return TYPE, None
        if len(lexeme.lstrip(b"-")) > 20:
            return TYPE, None
        value = int(lexeme)
        if operation == 2 and not 0 <= value <= U64_MAX:
            return TYPE, None
        if operation == 3 and not -(1 << 63) <= value <= (1 << 63) - 1:
            return TYPE, None
        bits = value & U64_MAX
    return 0, (kind, offset + begin, length, bits)


def load_oracle():
    path = os.environ.get("PIPECAT_JSON_ACCESS_ORACLE")
    if not path:
        return None
    artifact = Path(path).resolve()
    receipt_path = artifact.parent / "json-access-oracle.build.json"
    receipt = json.loads(receipt_path.read_text())
    if receipt.get("schema") != "pipecat.hia.json-access-oracle-build.v1" or receipt.get("test_only") is not True:
        raise RuntimeError("invalid access oracle receipt")
    validate_profile(receipt["serde_profile"])
    if receipt["shared_sha256"] != hashlib.sha256(artifact.read_bytes()).hexdigest():
        raise RuntimeError("access oracle artifact hash mismatch")
    if receipt["bridge_sha256"] != hashlib.sha256((HERE / "json_access_oracle.rs").read_bytes()).hexdigest():
        raise RuntimeError("access oracle bridge hash mismatch")
    lib = C.CDLL(str(artifact))
    lib.pc_serde_json_access.argtypes = [C.c_uint32, C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64,
                                        C.c_uint64, C.c_void_p, C.c_uint64]
    lib.pc_serde_json_access.restype = C.c_uint64
    lib.pc_serde_json_key_count.argtypes = [C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
    lib.pc_serde_json_key_count.restype = C.c_uint64
    ORACLE_REPORT.update(serde_profile=receipt["serde_profile"], bridge_sha256=receipt["bridge_sha256"],
                         artifact_sha256=receipt["shared_sha256"], rustc=receipt["rustc"],
                         receipt_sha256=hashlib.sha256(receipt_path.read_bytes()).hexdigest())
    return lib


def oracle_call(lib, operation, data, key=b"", index=0):
    source, query = Buffer(data), Buffer(key)
    target = Buffer(max(8, 6 * len(data) + 64), fill=0xBC)
    before = target.bytes()
    status = lib.pc_serde_json_access(operation, source.ptr, source.size, query.ptr, query.size,
                                     index, target.ptr, target.size)
    result = None if status >= 0x80000000 else target.bytes()[:status]
    assert source.bytes() == data and query.bytes() == key
    assert target.bytes() == (before if result is None else result + before[len(result):])
    source.assert_canaries()
    query.assert_canaries()
    target.assert_canaries()
    return status, result


def oracle_verify(lib, operation, data, key, index, status, metadata):
    actual_status, actual_bytes = oracle_call(lib, operation, data, key, index)
    COUNTS["actual_value_access_calls"] += 1
    evidence = {"status": actual_status, "result": None if actual_bytes is None else base64.b64encode(actual_bytes).decode()}
    if status in ADMISSION_ERRORS and actual_status in ADMISSION_ERRORS:
        return evidence
    if status:
        assert actual_status == status, (operation, data[:160], key[:80], status, actual_status)
        return evidence
    assert actual_status < 0x80000000, (operation, data[:160], actual_status)
    kind, begin, length, bits = metadata
    if operation in (2, 3):
        assert actual_bytes == struct.pack("<Q", bits), (data[:160], bits, actual_bytes)
    else:
        selected = data[begin:begin + length]
        canonical_status, canonical_bytes = oracle_call(lib, 4, selected)
        COUNTS["actual_selected_canonicalizations"] += 1
        assert canonical_status < 0x80000000 and canonical_bytes == actual_bytes, (data[:160], metadata, actual_bytes, canonical_bytes)
        expected_kind = {b"{": 1, b"[": 2, b'"': 3, b"t": 5, b"f": 6, b"n": 7}.get(actual_bytes[:1], 4)
        assert kind == expected_kind
        if operation == 0:
            source, query = Buffer(data), Buffer(key)
            count = lib.pc_serde_json_key_count(source.ptr, source.size, query.ptr, query.size)
            COUNTS["actual_decoded_key_count_calls"] += 1
            assert count == bits, (data[:160], key[:80], count, bits)
            evidence["decoded_key_count"] = count
            source.assert_canaries()
            query.assert_canaries()
    return evidence


def golden_inputs():
    cases = []
    numbers = ["0", "-0", "1", "-1", "1.0", "-1.0", "1e0", "0e99999", "-0e99999", "1e-99999",
               "1e308", "1e9999", "1.7976931348623158e308"]
    for boundary in (0, -(1 << 63), (1 << 63) - 1, (1 << 63), U64_MAX, U64_MAX + 1, -U64_MAX):
        numbers.extend(str(boundary + delta) for delta in range(-8, 9))
    for value in dict.fromkeys(numbers):
        for operation in (2, 3):
            cases.append((operation, (" \t" + value + "\r\n").encode(), b"", 0))
    key_pool = ["", "x", "é", "e\u0301", "😀", "\x00", "\"\\/", "\u2028"]
    for key in key_pool:
        literal = json.dumps(key, ensure_ascii=False).encode()
        escaped = json.dumps(key, ensure_ascii=True).encode()
        data = b"{" + literal + b":1," + escaped + b":[2,3]}"
        cases += [(0, data, key.encode(), 0), (0, data, b"missing", 0),
                  (0, data, (key + "x").encode(), 0)]
    arrays = [b"[]", b'[null,true,false,"x",0,-0,1.0,{},[]]',
              b' \n[{"x":0,"x":1},[1,2],"\\uD834\\uDD1E",18446744073709551615] ']
    for data in arrays:
        for index in list(range(12)) + [U64_MAX]:
            cases.append((1, data, b"", index))
    for data in (b"null", b"true", b'"x"', b"0", b"[]", b"{}"):
        for operation in range(4):
            cases.append((operation, data, b"x", 0))
    invalid = [b'{"x":1} trailing', b'{"x":1,"later":}', b'{"x":1e9999,"x":2}',
               b'{"x":1,"later":1e9999}', b'[1,2,NaN]', b'[1] trailing',
               b'{"x":1,"bad":"\\uD800"}', b'{"x":1}\xff', b"1e9999 trailing",
               b"[" * 128 + b"0" + b"]" * 128]
    for data in invalid:
        for operation in range(4):
            cases.append((operation, data, b"x", 0))
    rng = random.Random(0xACC151)
    values = [b"null", b"true", b"false", b"0", b"-0", b"1.0", b"1e0", b"18446744073709551615",
              b'{"a":1,"a":2}', b'["x",3]', b'"\\uD834\\uDD1E"']
    for _ in range(128):
        pairs = []
        for _ in range(rng.randrange(1, 10)):
            key = rng.choice(key_pool)
            encoded = json.dumps(key, ensure_ascii=bool(rng.randrange(2))).encode()
            pairs.append(encoded + b":" + rng.choice(values))
        data = b"{" + b",".join(pairs) + b"}"
        cases.append((0, data, rng.choice(key_pool + ["missing"]).encode(), 0))
    for _ in range(64):
        data = b"[" + b",".join(rng.choice(values) for _ in range(rng.randrange(12))) + b"]"
        cases.append((1, data, b"", rng.randrange(15)))
    return list(dict.fromkeys(cases))


def write_golden(path):
    lib = load_oracle()
    if lib is None:
        raise RuntimeError("golden generation requires the actual pinned serde oracle")
    records = []
    for operation, data, key, index in golden_inputs():
        status, metadata = metadata_reference(operation, data, key, index)
        observed = oracle_verify(lib, operation, data, key, index, status, metadata)
        records.append([operation, base64.b64encode(data).decode(), base64.b64encode(key).decode(), index,
                        status, metadata, observed])
    corpus = dict(schema="pipecat.hia.json-access-golden.v1", oracle=ORACLE_REPORT, encoding="base64",
                  cases_sha256=hashlib.sha256(json.dumps(records, sort_keys=True, separators=(",", ":")).encode()).hexdigest(),
                  cases=records)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(corpus, indent=2, sort_keys=True) + "\n")
    print(json.dumps({"status": "GOLDEN_WRITTEN", "cases": len(records), "cases_sha256": corpus["cases_sha256"]}))


class JsonAccessTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/json_access")
        cls.oracle = load_oracle()
        receipt = cls.lib.hia_receipt
        MODULE.update(module=receipt["module"], source_sha256=receipt["source_sha256"],
                      assembled_source_sha256=receipt["assembled_source_sha256"], inputs=receipt["inputs"],
                      artifact_sha256=receipt["artifacts"]["shared"]["artifact_sha256"],
                      claims=receipt["artifacts"]["shared"]["claims"])

    def invoke(self, operation, source, key, index, output, start=None, stop=None):
        name = "pc_json_" + NAMES[operation]
        args = [source.ptr, source.size]
        if start is not None:
            name += "_range"
            args += [start, stop]
        if operation == 0:
            args += [key.ptr, key.size]
        elif operation == 1:
            args += [index]
        args += [output.ptr, output.size]
        return getattr(self.lib, name)(*args)

    def check(self, operation, data, key=b"", index=0, capacity=40, ranges=False, expected_status=None):
        semantic_status, metadata = metadata_reference(operation, data, key, index)
        if expected_status is not None:
            self.assertEqual(semantic_status, expected_status, (operation, data[:160], key[:80], index))
        want = CAPACITY if semantic_status == 0 and capacity < 32 else semantic_status
        source, query, output = Buffer(data), Buffer(key), Buffer(capacity, fill=0x5A)
        before = output.bytes()
        status = self.invoke(operation, source, query, index, output)
        self.assertEqual(status, want, (operation, data[:160], key[:80], index, capacity))
        expected_bytes = struct.pack("<4Q", *metadata) if status == 0 else None
        self.assertEqual(output.bytes(), before if expected_bytes is None else expected_bytes + before[32:])
        self.assertEqual(source.bytes(), data)
        self.assertEqual(query.bytes(), key)
        source.assert_canaries()
        query.assert_canaries()
        output.assert_canaries()
        COUNTS[NAMES[operation] + "_calls"] += 1
        if self.oracle is not None:
            oracle_verify(self.oracle, operation, data, key, index, semantic_status, metadata)
        if ranges:
            prefix, suffix = b"\xff\x00\xc2", b"\x80\x00\xff"
            complete = prefix + data + suffix
            wrapped, target = Buffer(complete), Buffer(capacity, fill=0x5A)
            actual = self.invoke(operation, wrapped, query, index, target, len(prefix), len(prefix) + len(data))
            self.assertEqual(actual, status)
            shifted = None if metadata is None else (metadata[0], metadata[1] + len(prefix), metadata[2], metadata[3])
            packed = struct.pack("<4Q", *shifted) if status == 0 else None
            self.assertEqual(target.bytes(), before if packed is None else packed + before[32:])
            self.assertEqual(wrapped.bytes(), complete)
            wrapped.assert_canaries()
            target.assert_canaries()
            COUNTS[NAMES[operation] + "_range_calls"] += 1
        return status, metadata if status == 0 else None

    def test_committed_actual_serde_golden_corpus(self):
        corpus = json.loads(GOLDEN_PATH.read_text())
        self.assertEqual(corpus["schema"], "pipecat.hia.json-access-golden.v1")
        validate_profile(corpus["oracle"]["serde_profile"])
        self.assertEqual(corpus["oracle"]["bridge_sha256"], hashlib.sha256((HERE / "json_access_oracle.rs").read_bytes()).hexdigest())
        records = corpus["cases"]
        self.assertEqual(corpus["cases_sha256"], hashlib.sha256(json.dumps(records, sort_keys=True, separators=(",", ":")).encode()).hexdigest())
        inputs = [(op, base64.b64decode(data, validate=True), base64.b64decode(key, validate=True), index)
                  for op, data, key, index, _, _, _ in records]
        self.assertEqual(inputs, golden_inputs())
        for record, (operation, data, key, index) in zip(records, inputs):
            status, metadata, observed = record[4:]
            answer, actual = self.check(operation, data, key, index)
            self.assertEqual(answer, status)
            self.assertEqual(actual, None if metadata is None else tuple(metadata))
            if status in ADMISSION_ERRORS:
                self.assertIn(observed["status"], ADMISSION_ERRORS)
            elif status:
                self.assertEqual(observed["status"], status)
            else:
                self.assertLess(observed["status"], 0x80000000)
                if operation == 0:
                    self.assertEqual(metadata[3], observed["decoded_key_count"])
                if operation in (2, 3):
                    self.assertEqual(struct.pack("<Q", metadata[3]), base64.b64decode(observed["result"], validate=True))
            COUNTS["committed_actual_serde_cases"] += 1
        MODULE["golden_corpus_sha256"] = hashlib.sha256(GOLDEN_PATH.read_bytes()).hexdigest()
        MODULE["golden_cases_sha256"] = corpus["cases_sha256"]

    def test_last_decoded_duplicate_key_and_count(self):
        records = [(b'{"x":1,"x":2,"x":null}', b"x", 3),
                   (b'{"x":1,"\\u0078":2}', b"x", 2),
                   (b'{"/":1,"\\/":2,"\\u002f":3}', b"/", 3),
                   (b'{"\\u0000":1,"\\u0000":2}', b"\x00", 2),
                   ('{"é":1,"\\u00e9":2,"e\\u0301":3}'.encode(), "é".encode(), 2),
                   ('{"é":1,"\\u00e9":2,"e\\u0301":3}'.encode(), "e\u0301".encode(), 1),
                   ('{"😀":1,"\\ud83d\\uDE00":{"nested":true}}'.encode(), "😀".encode(), 2),
                   (b'{"":0,"":1,"other":{"":2}}', b"", 2)]
        for data, key, count in records:
            status, meta = self.check(0, data, key, ranges=True, expected_status=0)
            self.assertEqual(meta[3], count)
            self.check(0, data, key + b"missing", ranges=True, expected_status=MISSING)
        for kind, value in enumerate((b"{}", b"[]", b'"x"', b"-0", b"true", b"false", b"null"), 1):
            data = b'{"x":1,"\\u0078":' + value + b"}"
            _, meta = self.check(0, data, b"x", ranges=True)
            self.assertEqual(meta[0], kind)
            self.assertEqual(meta[3], 2)
        self.check(0, b'{"x":1}', b"\xff", expected_status=INVALID)
        self.check(0, b"[]", b"x", expected_status=TYPE)
        self.check(0, b"{}", b"x", expected_status=MISSING)
        COUNTS["explicit_duplicate_key_controls"] = len(records) + 7

    def test_every_unicode_scalar_decoded_key_equivalence(self):
        chars, escaped, size, count, batches = [], [], 0, 0, 0

        def flush():
            key = "".join(chars)
            literal = json.dumps(key, ensure_ascii=False).encode()
            alias = ('"' + "".join(escaped) + '"').encode()
            data = b"{" + literal + b":1," + alias + b":2}"
            status, meta = self.check(0, data, key.encode(), ranges=True, expected_status=0)
            self.assertEqual(data[meta[1]:meta[1] + meta[2]], b"2")
            self.assertEqual(meta[3], 2)

        for point in range(0x110000):
            if 0xD800 <= point <= 0xDFFF:
                continue
            if point < 0x10000:
                escape = "\\u%04x" % point
            else:
                value = point - 0x10000
                escape = "\\u%04x\\u%04x" % (0xD800 + (value >> 10), 0xDC00 + (value & 1023))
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
        COUNTS["unicode_scalars_in_equivalent_keys"] = count
        COUNTS["unicode_key_batches"] = batches

    def test_array_indices_and_nested_range_chaining(self):
        data = b' \n[null,true,false,"x",0,-0,1.0,{"x":1,"x":2},[3,4]]\t'
        for index in range(11):
            self.check(1, data, index=index, ranges=True)
        self.check(1, data, index=U64_MAX, ranges=True, expected_status=MISSING)
        self.check(1, b"[]", index=0, ranges=True, expected_status=MISSING)
        self.check(1, b"{}", index=0, ranges=True, expected_status=TYPE)
        source = Buffer(b'\xff{"data":{"items":[{"x":1,"\\u0078":2}]}}\x80')
        query_data, query_items, query_x = Buffer(b"data"), Buffer(b"items"), Buffer(b"x")
        meta = Buffer(32, fill=0x71)
        stop = source.size - 1
        self.assertEqual(self.invoke(0, source, query_data, 0, meta, 1, stop), 0)
        kind, start, size, count = struct.unpack("<4Q", meta.bytes())
        self.assertEqual((kind, count), (1, 1))
        self.assertEqual(self.invoke(0, source, query_items, 0, meta, start, start + size), 0)
        kind, start, size, count = struct.unpack("<4Q", meta.bytes())
        self.assertEqual((kind, count), (2, 1))
        self.assertEqual(self.invoke(1, source, query_x, 0, meta, start, start + size), 0)
        kind, start, size, aux = struct.unpack("<4Q", meta.bytes())
        self.assertEqual((kind, aux), (1, 0))
        self.assertEqual(self.invoke(0, source, query_x, 0, meta, start, start + size), 0)
        kind, start, size, count = struct.unpack("<4Q", meta.bytes())
        self.assertEqual((kind, count), (4, 2))
        self.assertEqual(self.invoke(2, source, query_x, 0, meta, start, start + size), 0)
        self.assertEqual(struct.unpack("<4Q", meta.bytes()), (4, start, size, 2))
        source.assert_canaries()
        meta.assert_canaries()
        COUNTS["nested_range_chain_calls"] = 5

    def test_exact_integer_boundaries_and_random_values(self):
        values = set(range(-4096, 4097))
        for boundary in (-(1 << 63), (1 << 63) - 1, (1 << 63), U64_MAX, U64_MAX + 1):
            values.update(range(boundary - 2048, boundary + 2049))
        rng = random.Random(0x1A64151)
        values.update(rng.getrandbits(64) for _ in range(4096))
        values.update(-rng.getrandbits(64) for _ in range(4096))
        for position, value in enumerate(sorted(values)):
            data = str(value).encode()
            for operation in (2, 3):
                self.check(operation, data, ranges=position % 1024 == 0)
                COUNTS["integer_boundary_and_random_controls"] += 1
        cases = [b"-0", b"0.0", b"1.0", b"1e0", b"1E+0", b"0e999999999999999999999", b"-0e9999999999999999999",
                 b"1e-9999999999999999999999", b"1e308", b"18446744073709551616", b"-9223372036854775809",
                 b'"1"', b"null", b"true", b"[]", b"{}"]
        for data in cases:
            for operation in (2, 3):
                self.check(operation, data, ranges=True, expected_status=TYPE)
        for data in (b"1e9999", b"-1e9999", b"1.7976931348623158e308"):
            for operation in (2, 3):
                self.check(operation, data, ranges=True, expected_status=RANGE)
        self.check(2, b"18446744073709551615", ranges=True, expected_status=0)
        self.check(3, b"-9223372036854775808", ranges=True, expected_status=0)
        self.check(2, b"0", ranges=True, expected_status=0)
        self.check(3, b"0", ranges=True, expected_status=0)
        COUNTS["stored_number_type_controls"] = len(cases) * 2 + 10

    def test_full_document_admission_before_lookup(self):
        records = [(0, b'{"x":1} trailing', INVALID), (0, b'{"x":1,"later":}', INVALID),
                   (0, b'{"x":1e9999,"x":2}', RANGE), (0, b'{"x":1,"later":1e9999}', RANGE),
                   (0, b'{"x":1,"bad":"\\uD800"}', INVALID), (0, b'{"x":1}\xff', INVALID),
                   (1, b'[1,2,NaN]', INVALID), (1, b'[1] trailing', INVALID),
                   (1, b'[1,1e9999]', RANGE), (1, b'[1,"\\uD800"]', INVALID)]
        for operation, data, expected in records:
            for capacity in (0, 31, 32, 64):
                self.check(operation, data, b"x", capacity=capacity, ranges=True, expected_status=expected)
                COUNTS["late_failure_atomicity_controls"] += 1
        for depth in (126, 127, 128):
            data = b"[" * depth + b"0" + b"]" * depth
            expected = DEPTH if depth == 128 else 0
            self.check(1, data, index=0, ranges=True, expected_status=expected)
        for data in (b"", b" ", b"01", b"+1", b"1.", b"1e", b"-00", b"NaN", b"Infinity"):
            for operation in range(4):
                self.check(operation, data, b"x", ranges=True, expected_status=INVALID)

    def test_capacity_and_semantic_failure_atomicity(self):
        records = [(0, b'{"x":true,"x":false}', b"x", 0), (1, b"[0,1]", b"", 1),
                   (2, b"18446744073709551615", b"", 0), (3, b"-9223372036854775808", b"", 0)]
        for operation, data, key, index in records:
            for capacity in range(32):
                self.assertEqual(self.check(operation, data, key, index, capacity, ranges=True)[0], CAPACITY)
                COUNTS["insufficient_metadata_capacity_controls"] += 1
            self.check(operation, data, key, index, 32, ranges=True, expected_status=0)
        for capacity in (0, 31, 32, 64):
            self.check(0, b"{}", b"x", capacity=capacity, ranges=True, expected_status=MISSING)
            self.check(1, b"[]", index=0, capacity=capacity, ranges=True, expected_status=MISSING)
            self.check(2, b"-0", capacity=capacity, ranges=True, expected_status=TYPE)
            self.check(3, b"1.0", capacity=capacity, ranges=True, expected_status=TYPE)
            self.check(0, b'{"x":1}', b"\xff", capacity=capacity, ranges=True, expected_status=INVALID)

    def test_random_objects_and_arrays(self):
        rng = random.Random(0xDA7A151)
        keys = ["", "type", "data", "x", "label", "id", "é", "e\u0301", "\x00", "😀", "\\/\""]
        values = [b"null", b"true", b"false", b"0", b"-0", b"1.0", b"1e0", b"18446744073709551615",
                  b'{"x":1,"x":2}', b'[1,2,"x"]', b'"\\uD834\\uDD1E"']
        for case in range(1024):
            fields = []
            for _ in range(rng.randrange(25)):
                key = rng.choice(keys)
                encoded = json.dumps(key, ensure_ascii=bool(rng.randrange(2))).encode()
                fields.append(encoded + b" : " + rng.choice(values))
            data = b"{ " + b",\n".join(fields) + b" }"
            key = rng.choice(keys + ["missing"]).encode()
            self.check(0, data, key, ranges=case % 16 == 0)
        for case in range(1024):
            data = b"[ " + b", ".join(rng.choice(values) for _ in range(rng.randrange(30))) + b" ]"
            self.check(1, data, index=rng.randrange(32), ranges=case % 16 == 0)
        COUNTS["random_object_queries"] = 1024
        COUNTS["random_array_queries"] = 1024

    def test_range_bounds_and_alias_refusals(self):
        from types import SimpleNamespace
        fake = lambda pointer, size: SimpleNamespace(ptr=pointer, size=size)
        for operation, data in enumerate((b'{"x":1}', b"[1]", b"1", b"-1")):
            source, query, output = Buffer(data), Buffer(b"x"), Buffer(64, fill=0x73)
            before = output.bytes()
            for begin, end in ((1, 0), (0, source.size + 1), (U64_MAX, U64_MAX), (0, U64_MAX), (0, 0)):
                self.assertEqual(self.invoke(operation, source, query, 0, output, begin, end), INVALID)
                self.assertEqual(output.bytes(), before)
                COUNTS["invalid_range_controls"] += 1
            for ranged in (False, True):
                bounds = (0, source.size) if ranged else (None, None)
                controls = [(fake(source.ptr, MAX_EXTENT + 1), query, output, 1),
                            (fake(None, 1), query, output, 2), (fake(U64_MAX, 2), query, output, 3),
                            (source, query, fake(output.ptr, MAX_EXTENT + 1), 1),
                            (source, query, fake(None, 1), 2), (source, query, fake(U64_MAX, 2), 3),
                            (source, query, fake(source.ptr, source.size), 4)]
                if operation == 0:
                    controls += [(source, fake(query.ptr, MAX_EXTENT + 1), output, 1),
                                 (source, fake(None, 1), output, 2), (source, fake(U64_MAX, 2), output, 3),
                                 (source, query, fake(query.ptr, query.size), 4)]
                for input_buffer, key_buffer, target, status in controls:
                    self.assertEqual(self.invoke(operation, input_buffer, key_buffer, 0, target, *bounds), status << 32)
                    self.assertEqual(output.bytes(), before)
                    COUNTS["foreign_buffer_refusals"] += 1
            self.assertEqual(source.bytes(), data)
            self.assertEqual(query.bytes(), b"x")
            source.assert_canaries()
            query.assert_canaries()
            output.assert_canaries()
        source, output = Buffer(b'{"x":1}'), Buffer(32)
        readonly_key_alias = fake(C.c_void_p(source.ptr.value + 2), 1)
        self.assertEqual(self.invoke(0, source, readonly_key_alias, 0, output), 0)
        self.assertEqual(struct.unpack("<4Q", output.bytes()), (4, 5, 1, 1))
        empty_key = Buffer(b'{"":true}')
        self.assertEqual(self.lib.pc_json_object_get(empty_key.ptr, empty_key.size, None, 0, output.ptr, output.size), 0)
        self.assertEqual(struct.unpack("<4Q", output.bytes()), (5, 4, 4, 1))
        source.assert_canaries()
        output.assert_canaries()
        empty_key.assert_canaries()

    def test_large_duplicate_counts_and_one_mib_limits(self):
        fields = [b'"x":0' if index % 2 == 0 else b'"\\u0078":1' for index in range(70000)]
        data = b"{" + b",".join(fields) + b"}"
        _, meta = self.check(0, data, b"x", expected_status=0)
        self.assertEqual(meta[3], 70000)
        self.assertEqual(data[meta[1]:meta[1] + meta[2]], b"1")
        self.check(0, b' {"x":1}' + b" " * (MAX_EXTENT - 8), b"x", expected_status=0)
        array = b"[" + b"0," * 69999 + b"0]"
        array += b" " * (MAX_EXTENT - len(array))
        self.check(1, array, index=69999, expected_status=0)
        self.check(1, array, index=70000, expected_status=MISSING)
        number = b"18446744073709551615" + b" " * (MAX_EXTENT - 20)
        self.check(2, number, expected_status=0)
        self.check(3, number, expected_status=TYPE)
        self.check(0, b"{}", b"x" * MAX_EXTENT, expected_status=MISSING)
        self.check(2, b"1" + b"0" * (MAX_EXTENT - 1), expected_status=RANGE)
        COUNTS["large_object_duplicate_count"] = 70000
        COUNTS["one_mib_and_large_controls"] = 8


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--oracle", type=Path)
    parser.add_argument("--require-oracle", action="store_true")
    parser.add_argument("--write-golden", type=Path)
    args = parser.parse_args()
    if args.oracle:
        os.environ["PIPECAT_JSON_ACCESS_ORACLE"] = str(args.oracle.resolve())
    if (args.require_oracle or args.write_golden) and not os.environ.get("PIPECAT_JSON_ACCESS_ORACLE"):
        parser.error("this mode requires --oracle or PIPECAT_JSON_ACCESS_ORACLE")
    if args.write_golden:
        write_golden(args.write_golden)
        return 0
    started = time.monotonic()
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromModule(sys.modules[__name__]))
    report = dict(schema="pipecat.hia.json-access-native-test.v1", status="PASS" if result.wasSuccessful() else "FAIL",
                  tests_run=result.testsRun, skipped_count=len(result.skipped), failure_count=len(result.failures),
                  error_count=len(result.errors), elapsed_seconds=round(time.monotonic() - started, 3),
                  counts=dict(COUNTS), module=MODULE, rust_oracle=ORACLE_REPORT,
                  test_source_sha256=hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
                  native_execution_exercised=bool(sum(COUNTS[name + "_calls"] for name in NAMES)),
                  actual_serde_access_exercised=bool(COUNTS["actual_value_access_calls"]),
                  committed_actual_serde_cases_exercised=bool(COUNTS["committed_actual_serde_cases"]),
                  floating_conversion_implemented=False, typed_envelope_admission_implemented=False,
                  provider_integration_qualified=False, whole_project_rewritten=False)
    if args.report:
        args.report.parent.mkdir(parents=True, exist_ok=True)
        args.report.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n")
    print(json.dumps({key: report[key] for key in ("status", "tests_run", "skipped_count", "elapsed_seconds", "counts")}, sort_keys=True))
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
