"""Native typed RTVI Envelope parsing against the unchanged Rust source."""
import argparse
import ctypes as C
import hashlib
import itertools
import json
import os
from pathlib import Path
import random
import struct
import sys
import tomllib
import unittest
from native import Buffer, load_module

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = Path(__file__).with_name("data") / "rtvi_envelope_oracle.json"
MAX = 1 << 20
JSON_ERROR, CAPACITY, WORKSPACE, LABEL, TYPE, LIMIT = (0x80000000 + n for n in range(1, 7))
SENTINEL = 0xA7
WORK_FILL = 0xD3
PREFIX = b'{"label":"rtvi-ai","type":"x"'
METRICS = dict(native_calls=0, original_calls=0, original_data_comparisons=0,
               golden_cases=0, unicode_surrogates=0, raw_byte_contexts=0,
               mutations=0, workspace_cases=0, metadata_capacity_cases=0,
               abi_refusals=0, limit_cases=0)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


class NumberLexeme(str):
    pass


DECODER = json.JSONDecoder(parse_int=NumberLexeme, parse_float=NumberLexeme)


def space(text, index):
    while index < len(text) and text[index] in " \t\r\n":
        index += 1
    return index


def kind(token):
    return {b"{": 1, b"[": 2, b'"': 3, b"t": 5, b"f": 6, b"n": 7}.get(token[:1], 4)


def nesting_peak(raw):
    """Independent structural peak over an already accepted ignored value."""
    depth = peak = 0
    quoted = escaped = False
    for byte in raw:
        if quoted:
            if escaped:
                escaped = False
            elif byte == 92:
                escaped = True
            elif byte == 34:
                quoted = False
        elif byte == 34:
            quoted = True
        elif byte in (91, 123):
            depth += 1
            peak = max(depth, peak)
        elif byte in (93, 125):
            depth -= 1
    assert depth == 0 and not quoted
    return peak


def locate(raw):
    """Use Python's independent decoder to recover original-byte field spans.

    surrogateescape is intentional: IgnoredAny accepts raw invalid UTF-8.
    This locator only runs after the original or an explicit control accepted.
    Deep ignored-value controls supply their already known spans separately.
    """
    text = raw.decode("utf-8", "surrogateescape")
    index = space(text, 0)
    root_kind = 1 if text[index] == "{" else 2
    close = "}" if root_kind == 1 else "]"
    index = space(text, index + 1)
    fields = {}
    ordinal = peak = 0
    names = ("label", "type", "id", "data")

    def offset(value):
        return len(text[:value].encode("utf-8", "surrogateescape"))

    while text[index] != close:
        if root_kind == 1:
            name, index = DECODER.raw_decode(text, index)
            index = space(text, index)
            assert text[index] == ":"
            index = space(text, index + 1)
        else:
            name = names[ordinal]
            ordinal += 1
        begin = index
        value, index = DECODER.raw_decode(text, index)
        a, b = offset(begin), offset(index)
        if name in names:
            assert name not in fields
            fields[name] = (a, b, value)
        else:
            peak = max(peak, nesting_peak(raw[a:b]))
        index = space(text, index)
        if text[index] == close:
            break
        assert text[index] == ","
        index = space(text, index + 1)
    return root_kind, fields, peak


def metadata(raw, located=None):
    root_kind, fields, peak = located or locate(raw)
    seen = sum(1 << i for i, name in enumerate(("label", "type", "id", "data")) if name in fields)
    label = fields["label"]
    message_type = fields["type"]
    result = [1, root_kind, seen, 0, label[0], label[1] - label[0],
              message_type[0], message_type[1] - message_type[0],
              len(message_type[2].encode("utf-8")), 0, 0, 0, 0, 0, 0, peak]
    if "id" in fields and fields["id"][2] is not None:
        a, b, value = fields["id"]
        result[3] |= 1
        result[9:12] = [a, b - a, len(value.encode("utf-8"))]
    if "data" in fields and fields["data"][2] is not None:
        a, b, _ = fields["data"]
        result[3] |= 2
        result[12:15] = [a, b - a, kind(raw[a:b])]
    return tuple(result)


def input_hashes():
    return {
        "source": digest(ROOT / "rust/crates/pipecat-protocol/src/rtvi.rs"),
        "library": digest(ROOT / "rust/crates/pipecat-protocol/src/lib.rs"),
        "lock": digest(ROOT / "rust/Cargo.lock"),
        "bridge": digest(Path(__file__).with_name("rtvi_envelope_oracle.rs")),
    }


def validate_profile(profile):
    assert profile["schema"] == "pipecat.hia.rtvi-envelope-original-oracle.v1"
    assert profile["inputs"] == input_hashes()
    locked = tomllib.loads((ROOT / "rust/Cargo.lock").read_text())["package"]
    expected = {(p["name"], p["version"]): (p.get("source"), p.get("checksum")) for p in locked}
    actual = profile["dependencies"]
    for package in actual:
        assert expected[(package["name"], package["version"])] == (
            package.get("source"), package.get("checksum"))
    selected = {package["name"]: package["version"] for package in actual}
    assert selected["serde"] == "1.0.229"
    assert selected["serde_json"] == "1.0.151"
    assert selected["base64"] == "0.22.1"
    assert profile["library_sha256"]
    assert profile["rustc"].startswith("rustc ")
    assert profile["cargo"].startswith("cargo ")


class Original:
    def __init__(self, path):
        self.path = Path(path).resolve()
        profiles = [parent / "oracle-build.json" for parent in self.path.parents]
        receipt = next(path for path in profiles if path.is_file())
        self.profile = json.loads(receipt.read_text())
        validate_profile(self.profile)
        assert digest(self.path) == self.profile["library_sha256"]
        self.lib = C.CDLL(str(self.path))
        self.lib.pc_rtvi_envelope_original.argtypes = [
            C.c_void_p, C.c_uint64, C.c_uint64, C.c_uint32, C.c_void_p, C.c_uint64]
        self.lib.pc_rtvi_envelope_original.restype = C.c_uint64
        self.lib.pc_rtvi_envelope_value_original.argtypes = [
            C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
        self.lib.pc_rtvi_envelope_value_original.restype = C.c_uint64

    def call(self, raw, limit=None):
        source = Buffer(raw)
        output = Buffer(max(256, len(raw) * 6 + 256), fill=SENTINEL)
        status = self.lib.pc_rtvi_envelope_original(
            source.ptr, source.size, MAX if limit is None else limit,
            0 if limit is None else 1, output.ptr, output.size)
        source.assert_canaries()
        output.assert_canaries()
        METRICS["original_calls"] += 1
        if status & 0x80000000:
            assert output.bytes() == bytes([SENTINEL]) * output.size
            return {"status": status}
        canonical = output.bytes()[:status]
        return {"status": 0, "canonical_hex": canonical.hex()}

    def value(self, raw):
        source = Buffer(raw)
        output = Buffer(max(256, len(raw) * 6 + 256), fill=SENTINEL)
        status = self.lib.pc_rtvi_envelope_value_original(source.ptr, source.size,
                                                          output.ptr, output.size)
        source.assert_canaries()
        output.assert_canaries()
        assert status < 0x80000000
        METRICS["original_data_comparisons"] += 1
        return output.bytes()[:status]


class RtviEnvelopeNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/rtvi_envelope")
        cls.original = Original(os.environ["PIPECAT_RTVI_ENVELOPE_ORACLE"]) if os.environ.get(
            "PIPECAT_RTVI_ENVELOPE_ORACLE") else None

    def call(self, raw, expected=None, *, limit=None, work_size=None, capacity=160,
             located=None, observed=None, compare=True):
        source = Buffer(raw)
        work = Buffer(len(raw) // 2 if work_size is None else work_size, fill=WORK_FILL)
        output = Buffer(capacity, fill=SENTINEL)
        if limit is None:
            status = self.lib.pc_rtvi_envelope_parse(source.ptr, source.size,
                                                     work.ptr, work.size, output.ptr, output.size)
        else:
            status = self.lib.pc_rtvi_envelope_parse_with_limit(
                source.ptr, source.size, limit, work.ptr, work.size, output.ptr, output.size)
        METRICS["native_calls"] += 1
        self.assertEqual(status >> 32, 0, (raw[:100], status))
        for buffer in (source, work, output):
            buffer.assert_canaries()
        self.assertEqual(source.bytes(), raw)
        if self.original and compare:
            actual = self.original.call(raw, limit)
            if observed is not None:
                self.assertEqual(actual, observed)
            observed = actual
        if expected is not None:
            self.assertEqual(status, expected, (raw[:160], status, expected))
        if observed is not None:
            self.assertEqual(status, observed["status"], (raw[:160], status, observed))
        if status != 0:
            self.assertEqual(output.bytes(), bytes([SENTINEL]) * capacity)
            return status
        self.assertGreaterEqual(capacity, 128)
        fields = struct.unpack("<16Q", output.bytes()[:128])
        wanted = metadata(raw, located)
        self.assertEqual(fields, wanted, raw[:160])
        self.assertEqual(output.bytes()[128:], bytes([SENTINEL]) * (capacity - 128))
        self.assertEqual(work.bytes()[fields[15]:], bytes([WORK_FILL]) * (work.size - fields[15]))
        if observed is not None:
            canonical = bytes.fromhex(observed["canonical_hex"])
            value = json.loads(canonical)
            label = json.loads(raw[fields[4]:fields[4] + fields[5]])
            message_type = json.loads(raw[fields[6]:fields[6] + fields[7]])
            self.assertEqual(label, value["label"])
            self.assertEqual(message_type, value["type"])
            if fields[3] & 1:
                ident = json.loads(raw[fields[9]:fields[9] + fields[10]])
                self.assertEqual(ident, value["id"])
            else:
                self.assertNotIn("id", value)
            if fields[3] & 2:
                self.assertIn("data", value)
                if self.original:
                    _, canonical_fields, _ = locate(canonical)
                    a, b, _ = canonical_fields["data"]
                    chosen = raw[fields[12]:fields[12] + fields[13]]
                    self.assertEqual(self.original.value(chosen), canonical[a:b])
            else:
                self.assertNotIn("data", value)
        return fields

    def test_01_mandatory_original_golden_corpus(self):
        corpus = json.loads(FIXTURE.read_text())
        self.assertEqual(corpus["schema"], "pipecat.hia.rtvi-envelope-golden.v1")
        validate_profile(corpus["oracle"])
        payload = json.dumps(corpus["cases"], sort_keys=True, separators=(",", ":")).encode()
        self.assertEqual(hashlib.sha256(payload).hexdigest(), corpus["cases_sha256"])
        self.assertGreaterEqual(len(corpus["cases"]), 500)
        for entry in corpus["cases"]:
            raw = bytes.fromhex(entry["input_hex"])
            self.call(raw, limit=entry["limit"], observed=entry["observed"])
            METRICS["golden_cases"] += 1

    def test_02_field_order_decoded_names_and_duplicate_options(self):
        values = [('"label"', '"rtvi-ai"'), ('"type"', '"send-text"'),
                  ('"id"', '""'), ('"data"', '{"a":1,"a":2}')]
        for order in itertools.permutations(values):
            raw = ("{ " + " , ".join(k + " : " + v for k, v in order) + " }").encode()
            self.call(raw, 0, work_size=0)
        for name in ("label", "type", "id", "data"):
            escaped = '"' + "".join("\\u%04x" % ord(c) for c in name) + '"'
            current = dict(label='"rtvi-ai"', type='"x"', id='null', data='null')
            raw = ("{" + ",".join((escaped if key == name else json.dumps(key)) + ":" + value
                                 for key, value in current.items()) + "}").encode()
            self.call(raw, 0)
            for first, second in [(current[name], current[name]), ("null", "null")]:
                duplicate = (raw[:-1] + b"," + json.dumps(name).encode() + b":" + second.encode() + b"}")
                self.call(duplicate, JSON_ERROR)
        for value in [b"null", b"0", b"1e9999", b'"\\ud800"', b'"\xff"', b'{"x":[]}']:
            self.call(PREFIX + b',"future":' + value + b',"future":' + value + b"}", 0)
        for raw, expected in [
            (b'{"label":"other","type":"x"}', LABEL),
            (b'{"label":"rtvi-ai","type":""}', TYPE),
            (b'{"label":"other","type":""}', LABEL),
            (b'{"label":"other","type":"","id":7}', JSON_ERROR),
            (b'{"label":"other","type":""} false', JSON_ERROR),
            (b'{"label":"rtvi-ai","type":"\\u0000","id":"\\u0000"}', 0),
            (b'{"label":"rtvi-ai","type":"future-extension"}', 0),
        ]:
            self.call(raw, expected)

    def test_03_positional_struct_arrays_and_typed_fields(self):
        for suffix in (b"", b",null", b",null,null", b',"i"', b',"i",false', b',"",[]'):
            self.call(b'["rtvi-ai","x"' + suffix + b"]", 0, work_size=0)
        for raw in [b"[]", b'["rtvi-ai"]', b'["rtvi-ai","x",null,null,null]',
                    b'["rtvi-ai","x",]', b'["rtvi-ai","x",1]', b'["rtvi-ai","x",[],null]']:
            self.call(raw, JSON_ERROR)
        types = [b"null", b"false", b"true", b"0", b"1.0", b"[]", b"{}", b'""', b'"x"']
        for field in ("label", "type", "id", "data"):
            for token in types:
                raw = b"{" + b",".join(json.dumps(name).encode() + b":" +
                    (token if name == field else b'"rtvi-ai"' if name == "label" else b'"x"')
                    for name in ("label", "type", "id", "data")) + b"}"
                if self.original:
                    self.call(raw)
                else:
                    if field in ("label", "type") and not token.startswith(b'"'):
                        expected = JSON_ERROR
                    elif field == "id" and token != b"null" and not token.startswith(b'"'):
                        expected = JSON_ERROR
                    elif field == "label":
                        expected = LABEL
                    elif field == "type" and token == b'""':
                        expected = TYPE
                    else:
                        expected = 0
                    self.call(raw, expected)

    def test_04_ignored_strings_preserve_serde_byte_and_surrogate_policy(self):
        for byte in range(256):
            token = b'"' + bytes([byte]) + b'"'
            ignored_ok = byte >= 32 and byte not in (34, 92)
            strict_ok = ignored_ok and byte < 128
            self.call(PREFIX + b',"future":' + token + b"}", 0 if ignored_ok else JSON_ERROR)
            self.call(PREFIX + b',"data":' + token + b"}", 0 if strict_ok else JSON_ERROR)
            self.call(PREFIX + b',"id":' + token + b"}", 0 if strict_ok else JSON_ERROR)
            self.call(PREFIX + b"," + token + b":0}", 0 if strict_ok else JSON_ERROR)
            METRICS["raw_byte_contexts"] += 4
        for value in range(0xD800, 0xE000):
            token = ('"\\u%04x"' % value).encode()
            self.call(PREFIX + b',"future":{"' + b'x":[' + token + b"]}}", 0)
            self.call(PREFIX + b',"data":' + token + b"}", JSON_ERROR)
            self.call(PREFIX + b"," + token + b":0}", JSON_ERROR)
            METRICS["unicode_surrogates"] += 1
        for escape in [b'\\ud800\\ud800', b'\\udfff\\ud800', b'\\ud800x', b'\\ud800\\n',
                       b'\\u0000', b'\\udbff\\udfff', b'\\ud800\\udc00']:
            self.call(PREFIX + b',"future":"' + escape + b'"}', 0)
        for escape in [b"\\", b"\\x", b"\\u", b"\\u123", b"\\u12g4", b"\\v", b"\\U0000"]:
            self.call(PREFIX + b',"future":"' + escape + b'"}', JSON_ERROR)
        rng = random.Random(221944)
        for _ in range(400):
            text = "".join(chr(rng.choice([0, 9, 34, 47, 92, 127, 0x80, 0x7FF, 0x800,
                                           0xFFFF, 0x10000, 0x10FFFF, 0x1F407]))
                           for _ in range(rng.randrange(1, 12)))
            for ascii_only in (True, False):
                token = json.dumps(text, ensure_ascii=ascii_only).encode()
                self.call(PREFIX + b',"id":' + token + b',"data":' + token + b"}", 0)

    def test_05_number_ranges_and_recursion_context(self):
        numbers = [b"0", b"-0", b"0.0", b"-0e99999999999999999999999",
                   b"1e9999", b"-1e9999", b"1e-99999999999999999999999999",
                   b"1.7976931348623157e308", b"1.7976931348623158e308",
                   b"18446744073709551615", b"18446744073709551616",
                   b"-9223372036854775809", b"9" * 20000, b"0." + b"0" * 20000 + b"1",
                   b"1e+" + b"0" * 20000 + b"1"]
        finite = [True, True, True, True, False, False, True, True, False,
                  True, True, True, False, True, True]
        for number, okay in zip(numbers, finite):
            self.call(PREFIX + b',"future":' + number + b"}", 0)
            self.call(PREFIX + b',"data":' + number + b"}", 0 if okay else JSON_ERROR)
        for invalid in [b"00", b"-01", b"01.0", b"+1", b"1.", b".1", b"1e", b"1e+",
                        b"--1", b"NaN", b"Infinity", b"-Infinity", b"1e+-2"]:
            self.call(PREFIX + b',"future":' + invalid + b"}", JSON_ERROR)
            self.call(PREFIX + b',"data":' + invalid + b"}", JSON_ERROR)
        for depth in list(range(1, 132)) + [256]:
            for token, closing in [(b"[", b"]"), (b'{"x":', b"}")]:
                value = token * depth + b"0" + closing * depth
                self.call(PREFIX + b',"future":' + value + b"}", 0)
                self.call(PREFIX + b',"data":' + value + b"}", 0 if depth <= 126 else JSON_ERROR)

    def test_06_caller_stack_supports_deep_ignored_values(self):
        fields = {"label": (9, 18, "rtvi-ai"), "type": (26, 29, "x")}
        for depth in [1, 2, 127, 128, 1000, 10000, 70000]:
            raw = PREFIX + b',"future":' + b"[" * depth + b"0" + b"]" * depth + b"}"
            located = (1, fields, depth)
            self.call(raw, 0, work_size=depth, located=located)
            self.call(raw, WORKSPACE, work_size=depth - 1, located=located, compare=False)
            self.call(raw[:-2] + b"}" + raw[-1:], JSON_ERROR, work_size=depth)
            METRICS["workspace_cases"] += 3
        # Mixed frames ensure the explicit stack checks every closer's type.
        for depth in [2, 130, 5000]:
            raw = PREFIX + b',"future":' + b'[{"\xff":' * depth + b'"\\ud800"' + b"}]" * depth + b"}"
            self.call(raw, 0, work_size=2 * depth, located=(1, fields, 2 * depth))
            self.call(raw[:-3] + b"]}" + raw[-1:], JSON_ERROR, work_size=2 * depth)
            METRICS["workspace_cases"] += 2
        prefix = PREFIX + b',"future":'
        depth = (MAX - len(prefix) - 2) // 2
        raw = prefix + b"[" * depth + b"0" + b"]" * depth + b"}"
        raw += b" " * (MAX - len(raw))
        self.assertEqual(len(raw), MAX)
        self.call(raw, 0, work_size=depth, located=(1, fields, depth))
        METRICS["workspace_cases"] += 1

    def test_07_limits_and_atomic_metadata_capacity(self):
        raw = PREFIX + b',"id":"","data":{"z":1,"a":2,"z":3}}'
        for capacity in range(128):
            self.call(raw, CAPACITY, work_size=0, capacity=capacity, compare=False)
            METRICS["metadata_capacity_cases"] += 1
        self.call(raw, 0, work_size=0, capacity=128)
        for limit in [0, 1, len(raw) - 1, len(raw), len(raw) + 1, MAX, (1 << 64) - 1]:
            self.call(raw, LIMIT if limit < len(raw) else 0, limit=limit)
            METRICS["limit_cases"] += 1
        self.call(b"invalid", LIMIT, limit=0)
        self.call(b"invalid", JSON_ERROR, limit=100)
        base = b'{"label":"rtvi-ai","type":"'
        raw = base + b"x" * (MAX - len(base) - 2) + b'"}'
        self.assertEqual(len(raw), MAX)
        self.call(raw, 0, work_size=0)
        self.call(raw, LIMIT, limit=MAX - 1, work_size=0)
        self.call(raw, 0, limit=MAX, work_size=0)
        METRICS["limit_cases"] += 5
        invalid_suffixes = [
            b',"label":"rtvi-ai"}', b',"type":null}', b',"id":2}', b',"data":1e9999}',
            b',"data":"\\ud800"}', b',"data":{"x":"\xff"}}', b',"future":[1,]}',
            b',"future":{"x":0,}}', b',"future":"\\u00gg"}', b',"future":true false}',
            b',"future":[]]','}x'.encode(),
        ]
        for suffix in invalid_suffixes:
            raw = PREFIX + b',"future":[[[[0]]]]' + suffix
            self.call(raw, JSON_ERROR, work_size=8, capacity=128)
            self.call(raw, JSON_ERROR, work_size=8, capacity=0)

    def test_08_original_deterministic_mutations(self):
        rng = random.Random(718733)
        seeds = [
            PREFIX + b"}",
            b'["rtvi-ai","raw-audio","17",{"sampleRate":16000,"base64Audio":"AA=="}]',
            b'{"data":{"a":1,"a":2},"type":"x","id":null,"label":"rtvi-ai","future":[null,1e9999]}',
            b'{"label":"\\u0072tvi-ai","type":"x","future":{"\\ud800":["\xff",1e99999]}}',
        ]
        # Mandatory CI controls exercise the same mutation corpus through the
        # recorded original outcomes. The live suite adds 3,000 fresh cases.
        if self.original:
            for _ in range(3000):
                raw = bytearray(rng.choice(seeds))
                for _ in range(rng.randrange(1, 4)):
                    operation = rng.randrange(3)
                    at = rng.randrange(len(raw) + 1)
                    if operation == 0:
                        raw[at:at] = bytes([rng.randrange(256)])
                    elif operation == 1 and at < len(raw):
                        del raw[at]
                    elif at < len(raw):
                        raw[at] = rng.randrange(256)
                self.call(bytes(raw))
                METRICS["mutations"] += 1
        # These explicit controls always run, including without Rust installed.
        for raw in [b"", b" ", b"null", b"true", b"0", b'""', b"{}", b"[]",
                    PREFIX + b",}", PREFIX + b"}{}", PREFIX + b"}\xef\xbb\xbf",
                    b"\xef\xbb\xbf" + PREFIX + b"}",
                    PREFIX + b',"future":[[0]]', PREFIX + b',"future":falseX}']:
            self.call(raw, JSON_ERROR)

    def test_09_borrowed_guards_precede_stack_and_metadata_changes(self):
        source = Buffer(PREFIX + b"}")
        work = Buffer(128, fill=WORK_FILL)
        output = Buffer(160, fill=SENTINEL)
        original_work, original_output = work.bytes(), output.bytes()
        wrap = C.c_void_p((1 << 64) - 2)
        for mode in (0, 1):
            def invoke(sp, sn, wp, wn, op, on):
                if mode == 0:
                    return self.lib.pc_rtvi_envelope_parse(sp, sn, wp, wn, op, on)
                return self.lib.pc_rtvi_envelope_parse_with_limit(sp, sn, MAX, wp, wn, op, on)
            cases = [
                (source.ptr, MAX + 1, work.ptr, work.size, output.ptr, output.size, 1),
                (source.ptr, source.size, work.ptr, MAX + 1, output.ptr, output.size, 1),
                (source.ptr, source.size, work.ptr, work.size, output.ptr, MAX + 1, 1),
                (None, 1, work.ptr, work.size, output.ptr, output.size, 2),
                (source.ptr, source.size, None, 1, output.ptr, output.size, 2),
                (source.ptr, source.size, work.ptr, work.size, None, 1, 2),
                (wrap, 8, work.ptr, work.size, output.ptr, output.size, 3),
                (source.ptr, source.size, wrap, 8, output.ptr, output.size, 3),
                (source.ptr, source.size, work.ptr, work.size, wrap, 8, 3),
                (source.ptr, source.size, source.ptr, 1, output.ptr, output.size, 4),
                (source.ptr, source.size, work.ptr, work.size, source.ptr, 1, 4),
                (source.ptr, source.size, output.ptr, 1, output.ptr, output.size, 4),
                (source.ptr, source.size, work.ptr, work.size, C.c_void_p(work.ptr.value + 127), 1, 4),
            ]
            for sp, sn, wp, wn, op, on, status in cases:
                result = invoke(sp, sn, wp, wn, op, on)
                self.assertEqual(result >> 32, status)
                self.assertEqual(result & 0xFFFFFFFF, 0)
                self.assertEqual(work.bytes(), original_work)
                self.assertEqual(output.bytes(), original_output)
                METRICS["abi_refusals"] += 1
            self.assertEqual(invoke(source.ptr, source.size, None, 0, output.ptr, output.size), 0)
            C.memset(output.ptr, SENTINEL, output.size)
            self.assertEqual(invoke(source.ptr, source.size, None, 0, None, 0), CAPACITY)
            self.assertEqual(invoke(None, 0, None, 0, None, 0), JSON_ERROR)
        for value in (source, work, output):
            value.assert_canaries()

    def test_10_unaligned_metadata_and_native_build_provenance(self):
        source = Buffer(PREFIX + b',"id":"x","data":true}')
        work = Buffer(17, fill=WORK_FILL)
        output = Buffer(131, fill=SENTINEL)
        status = self.lib.pc_rtvi_envelope_parse(
            source.ptr, source.size, C.c_void_p(work.ptr.value + 1), 16,
            C.c_void_p(output.ptr.value + 1), 128)
        self.assertEqual(status, 0)
        self.assertEqual(struct.unpack("<16Q", output.bytes()[1:129]), metadata(source.bytes()))
        self.assertEqual(output.bytes()[:1] + output.bytes()[129:], bytes([SENTINEL]) * 3)
        self.assertEqual(work.bytes(), bytes([WORK_FILL]) * 17)
        for value in (source, work, output):
            value.assert_canaries()
        receipt = self.lib.hia_receipt
        claims = receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for name in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertFalse(claims[name])
        self.assertEqual(receipt["artifacts"]["shared"]["binary_inventory"]["unresolved_imports"], ["abort"])


def golden_inputs():
    cases = []
    def add(raw, limit=None):
        cases.append((raw, limit))
    for raw in [b"", b" ", b"null", b"true", b"false", b"0", b'""', b"{}", b"[]",
                PREFIX + b"}", b'["rtvi-ai","x"]', b'["rtvi-ai","x",null]',
                b'["rtvi-ai","x",null,null]', b'["rtvi-ai","x","",{}]',
                b'["rtvi-ai","x",null,null,null]',
                b'{"label":"other","type":"x"}', b'{"label":"rtvi-ai","type":""}',
                b'{"label":"other","type":"","id":1}']:
        add(raw)
    for label in [b'"rtvi-ai"', b'"\\u0072tvi-ai"', b'"other"', b'""', b"null", b"7"]:
        for message_type in [b'"x"', b'"\\u0000"', b'""', b"null", b"{}"]:
            for ident in [b"", b',"id":null', b',"id":""', b',"id":7']:
                add(b'{"label":' + label + b',"type":' + message_type + ident + b"}")
    tokens = [b"null", b"true", b"false", b"[]", b"{}", b"0", b"-0", b"1.0", b"1e0",
              b"1e9999", b"-1e9999", b"0e999999999999999999999", b"1e-999999999999999999999",
              b"1.7976931348623157e308", b"1.7976931348623158e308",
              b"18446744073709551615", b"18446744073709551616",
              b'"\\ud800"', b'"\\udc00"', b'"\\udbff\\udfff"', b'"\xff"', b'"\xc0\xaf"',
              b'{"\xff":"\\ud800"}', b'["\\ud800",1e9999,"\xff"]',
              b'{"x":1,"x":2}', b"NaN", b"Infinity", b"00", b"1.", b"1e+", b"1e-",
              b"[1,]", b'{"x":0,}', b'"\\x"', b'"\\u12g4"', b'"\\u0000"']
    for token in tokens:
        for field in (b"data", b"future", b"id"):
            add(PREFIX + b',"' + field + b'":' + token + b"}")
    for name in ["label", "type", "id", "data"]:
        escaped = ('"' + "".join("\\u%04x" % ord(c) for c in name) + '"').encode()
        token = b'"rtvi-ai"' if name == "label" else b'"x"' if name == "type" else b"null"
        initial = b'{"label":"rtvi-ai","type":"x","id":null,"data":null'
        add(initial + b"," + escaped + b":" + token + b"}")
    for byte in range(0, 256, 3):
        for field in (b"future", b"data"):
            add(PREFIX + b',"' + field + b'":"' + bytes([byte]) + b'"}')
    for depth in [0, 1, 2, 125, 126, 127, 128, 129, 140]:
        for field in (b"future", b"data"):
            add(PREFIX + b',"' + field + b'":' + b"[" * depth + b"0" + b"]" * depth + b"}")
    for name in ["label", "type", "id", "data"]:
        for token in ["rtvi-ai", "type", "", "\0", "é", "中文", "🦀", "\u2028\u2029"]:
            value = {"label": "rtvi-ai", "type": "x", "id": None, "data": None}
            value[name] = token
            for ascii_only in (False, True):
                add(json.dumps(value, ensure_ascii=ascii_only, separators=(",", ":")).encode())
    raw = PREFIX + b"}"
    for limit in [0, 1, len(raw) - 1, len(raw), len(raw) + 1, MAX, (1 << 64) - 1]:
        add(raw, limit)
    add(b"not-json", 0)
    add(b"not-json", 1024)
    rng = random.Random(441901)
    seeds = [PREFIX + b"}",
             b'["rtvi-ai","x",null,{"a":1}]',
             PREFIX + b',"future":{"\\ud800":["\xff",1e99999]}}',
             PREFIX + b',"id":"i","data":{"a":1,"a":2}}']
    for _ in range(550):
        raw = bytearray(rng.choice(seeds))
        for _ in range(rng.randrange(1, 4)):
            at = rng.randrange(len(raw) + 1)
            operation = rng.randrange(3)
            if operation == 0:
                raw[at:at] = bytes([rng.randrange(256)])
            elif operation == 1 and at < len(raw):
                del raw[at]
            elif at < len(raw):
                raw[at] = rng.randrange(256)
        add(bytes(raw))
    return list(dict.fromkeys(cases))


def write_golden(original):
    records = []
    for raw, limit in golden_inputs():
        observed = original.call(raw, limit)
        if observed["status"] == 0:
            expected = metadata(raw)
            canonical = bytes.fromhex(observed["canonical_hex"])
            result = json.loads(canonical)
            assert json.loads(raw[expected[6]:expected[6] + expected[7]]) == result["type"]
            if expected[3] & 1:
                assert json.loads(raw[expected[9]:expected[9] + expected[10]]) == result["id"]
            if expected[3] & 2:
                _, fields, _ = locate(canonical)
                a, b, _ = fields["data"]
                assert original.value(raw[expected[12]:expected[12] + expected[13]]) == canonical[a:b]
        records.append(dict(input_hex=raw.hex(), limit=limit, observed=observed))
    payload = json.dumps(records, sort_keys=True, separators=(",", ":")).encode()
    corpus = dict(schema="pipecat.hia.rtvi-envelope-golden.v1",
                  oracle=original.profile, cases_sha256=hashlib.sha256(payload).hexdigest(),
                  cases=records)
    FIXTURE.write_text(json.dumps(corpus, indent=2, sort_keys=True) + "\n")
    print(json.dumps(dict(status="GOLDEN_WRITTEN", cases=len(records),
                          cases_sha256=corpus["cases_sha256"], path=str(FIXTURE))))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report")
    parser.add_argument("--oracle")
    parser.add_argument("--write-golden", action="store_true")
    args, remaining = parser.parse_known_args()
    if args.oracle:
        os.environ["PIPECAT_RTVI_ENVELOPE_ORACLE"] = args.oracle
    if args.write_golden:
        if not os.environ.get("PIPECAT_RTVI_ENVELOPE_ORACLE"):
            parser.error("--write-golden requires a built original-source oracle")
        write_golden(Original(os.environ["PIPECAT_RTVI_ENVELOPE_ORACLE"]))
        return
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(RtviEnvelopeNativeTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    module = getattr(RtviEnvelopeNativeTests, "lib", None)
    original = getattr(RtviEnvelopeNativeTests, "original", None)
    report = dict(schema="pipecat.hia.rtvi-envelope-tests.v1",
                  status="PASS" if result.wasSuccessful() else "FAIL",
                  tests=result.testsRun, skips=len(result.skipped),
                  failures=len(result.failures), errors=len(result.errors),
                  metrics=METRICS, live_original=original is not None,
                  original_profile=original.profile if original else None,
                  fixture_sha256=digest(FIXTURE),
                  source_sha256=digest(ROOT / "hia/protocol/rtvi_envelope.hia"),
                  abi_sha256=digest(ROOT / "hia/protocol/rtvi_envelope.abi.json"),
                  module=module.hia_receipt if module else None)
    if args.report:
        Path(args.report).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({key: value for key, value in report.items() if key not in (
        "module", "original_profile")}, sort_keys=True))
    raise SystemExit(0 if result.wasSuccessful() else 1)


if __name__ == "__main__":
    main()



