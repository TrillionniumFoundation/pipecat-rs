"""All original RTVI ClientCommand variants executed in native HIA."""
import argparse
import base64
import copy
import ctypes as C
import hashlib
import itertools
import json
import os
from pathlib import Path
import random
import struct
import tomllib
import unittest
from native import Buffer, load_module
from test_rtvi_envelope_native import DECODER, NumberLexeme, kind, locate, metadata as envelope_metadata, space

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = Path(__file__).with_name("data") / "rtvi_client_oracle.json"
MAX = 1 << 20
JSON_ERROR, CAPACITY, WORKSPACE, LABEL, TYPE, LIMIT, MISSING_ID, INVALID_FIELD, BASE64_ERROR = (
    0x80000000 + i for i in range(1, 10))
FILL, WORK_FILL = 0xA7, 0xD3
VARIANTS = ["client-ready", "disconnect-bot", "client-message", "send-text", "send-file",
            "raw-audio", "raw-audio-batch", "dtmf", "llm-function-call-result", "ui-event",
            "ui-snapshot", "ui-cancel-job-group"]
FIELDS = [
    [("version", True), ("about", True)], [],
    [("t", False), ("d", True)],
    [("content", False), ("options", True)],
    [("content", False), ("file", False), ("options", True)],
    [("base64Audio", False), ("sampleRate", False), ("numChannels", False)],
    [("base64AudioBatch", False), ("sampleRate", False), ("numChannels", False)],
    [("buttons", False)],
    [("function_name", False), ("tool_call_id", False), ("arguments", False), ("result", False)],
    [("event", False), ("payload", True)],
    [("tree", False)],
    [("job_id", False), ("reason", True)],
]
BASELINES = [
    {"version": "2.2.0", "about": {"library": "test", "library_version": "1", "platform": "web",
                                     "platform_version": "2", "platform_details": {"extra": None}}},
    None,
    {"t": "custom", "d": {"x": 1}},
    {"content": "hello", "options": {"run_immediately": True, "audio_response": False}},
    {"content": "file", "file": {"format": "pcm", "name": "", "source": {"type": "bytes", "bytes": "AAA=",
                   "width": 1, "height": 4294967295}}, "options": {"run_immediately": True,
                   "audio_response": False, "custom_options": {"extra": None}}},
    {"base64Audio": "AAA=", "sampleRate": 8000, "numChannels": 1},
    {"base64AudioBatch": ["AAA=", ""], "sampleRate": 16000, "numChannels": 1},
    {"buttons": ["0", "*", "#", {"9": None}]},
    {"function_name": "f", "tool_call_id": "t", "arguments": {}, "result": None},
    {"event": "click", "payload": {"x": None}},
    {"tree": {"root": {"ref": "r", "role": "button", "name": "N", "value": "V", "state": ["checked"],
                         "level": 0, "colcount": 1, "rowcount": 4294967295,
                         "children": [{"ref": "c", "role": "text"}]},
              "captured_at": 17, "selection": {"ref": "r", "text": "", "start_offset": 0, "end_offset": 18446744073709551615}}},
    {"job_id": "job", "reason": ""},
]
METRICS = dict(native_calls=0, original_calls=0, reconstructed_commands=0, golden_cases=0,
               metadata_capacities=0, foreign_refusals=0, mutations=0,
               valid_audio_records=0, recursive_nodes=0)


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def quote(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode()


def message(variant, data, *, ident="", include_data=True, array=False):
    if array:
        return quote(["rtvi-ai", variant, ident, data])
    value = dict(label="rtvi-ai", type=variant, id=ident)
    if include_data:
        value["data"] = data
    return quote(value)


def field_spans(raw, span):
    """Independent stdlib decoding, preserving last source occurrence offsets."""
    if span is None:
        return {}, []
    begin, end = span
    text = raw[begin:end].decode()
    index = space(text, 0)
    if text[index] not in "[{":
        return {}, []
    object_root = text[index] == "{"
    close = "}" if object_root else "]"
    index = space(text, index + 1)
    mapping, sequence = {}, []
    while text[index] != close:
        name = None
        if object_root:
            name, index = DECODER.raw_decode(text, index)
            index = space(text, index)
            assert text[index] == ":"
            index = space(text, index + 1)
        start = index
        value, index = DECODER.raw_decode(text, index)
        a = begin + len(text[:start].encode())
        b = begin + len(text[:index].encode())
        result = (a, b, value)
        if object_root:
            mapping[name] = result
        else:
            sequence.append(result)
        index = space(text, index)
        if text[index] == close:
            break
        assert text[index] == ","
        index = space(text, index + 1)
    return mapping, sequence


def about_valid(value):
    names = ["library", "library_version", "platform", "platform_version", "platform_details"]
    if isinstance(value, list):
        if not 1 <= len(value) <= 5:
            return False
        value = dict(zip(names, value))
    if not isinstance(value, dict) or not isinstance(value.get("library"), str) or isinstance(
            value.get("library"), NumberLexeme):
        return False
    return all(value.get(name) is None or isinstance(value[name], str) and not isinstance(
        value[name], NumberLexeme) for name in names[1:4])


def payload_fields(raw):
    _, outer, _ = locate(raw)
    name = outer["type"][2]
    variant = VARIANTS.index(name) + 1
    data = outer.get("data")
    span = (data[0], data[1]) if data and data[2] is not None else None
    mapping, sequence = field_spans(raw, span)
    values = []
    for index, (key, optional) in enumerate(FIELDS[variant - 1]):
        selected = mapping.get(key) if not sequence else sequence[index] if index < len(sequence) else None
        if variant == 1:
            selected = mapping.get(key)
            if selected and key == "version" and not (
                isinstance(selected[2], str) and not isinstance(selected[2], NumberLexeme)):
                selected = None
            if selected and key == "about" and not about_valid(selected[2]):
                selected = None
        if optional and selected and selected[2] is None:
            selected = None
        values.append(selected)
    return variant, values


def wanted_metadata(raw, canonical):
    outer = list(envelope_metadata(raw))
    variant, values = payload_fields(raw)
    command = json.loads(canonical)
    data = command.get("data")
    aux1 = aux2 = 0
    if variant == 5:
        source = data["file"]["source"]
        if source["type"] == "bytes":
            aux1 = len(base64.b64decode(source["bytes"], validate=True))
    elif variant == 6:
        aux1, aux2 = len(base64.b64decode(data["base64Audio"], validate=True)), 1
    elif variant == 7:
        aux1 = sum(len(base64.b64decode(x, validate=True)) for x in data["base64AudioBatch"])
        aux2 = len(data["base64AudioBatch"])
    elif variant == 8:
        aux1 = len(data["buttons"])
    words = outer + [variant, len(values), aux1, aux2]
    for index in range(4):
        if index >= len(values):
            words += [0] * 5
            continue
        value = values[index]
        if value is None:
            words += [index + 1, 0, 0, 0, 0]
            continue
        a, b, decoded = value
        token_kind = kind(raw[a:b])
        aux = len(decoded.encode()) if token_kind == 3 else len(decoded) if token_kind == 2 else 0
        if variant in (6, 7) and index in (1, 2):
            aux = int(decoded)
        words += [index + 1, token_kind, a, b - a, aux]
    assert len(words) == 40
    return tuple(words)


def reconstructed(raw, words):
    variant = words[16]
    fields = []
    for index, (name, _) in enumerate(FIELDS[variant - 1]):
        record = words[20 + index * 5:25 + index * 5]
        _, token_kind, start, length, _ = record
        if token_kind:
            fields.append(quote(name) + b":" + raw[start:start + length])
    data = b"{" + b",".join(fields) + b"}" if variant != 2 else b"null"
    return b'{"label":"rtvi-ai","type":' + quote(VARIANTS[variant - 1]) + b',"id":"","data":' + data + b"}"


def input_hashes():
    return {
        "source": digest(ROOT / "rust/crates/pipecat-protocol/src/rtvi.rs"),
        "library": digest(ROOT / "rust/crates/pipecat-protocol/src/lib.rs"),
        "lock": digest(ROOT / "rust/Cargo.lock"),
        "bridge": digest(Path(__file__).with_name("rtvi_client_oracle.rs")),
    }


def validate_profile(profile):
    assert profile["schema"] == "pipecat.hia.rtvi-client-original-oracle.v1"
    assert profile["inputs"] == input_hashes()
    locked = tomllib.loads((ROOT / "rust/Cargo.lock").read_text())["package"]
    expected = {(p["name"], p["version"]): (p.get("source"), p.get("checksum")) for p in locked}
    for package in profile["dependencies"]:
        assert expected[(package["name"], package["version"])] == (
            package.get("source"), package.get("checksum"))
    versions = {p["name"]: p["version"] for p in profile["dependencies"]}
    assert versions["serde"] == "1.0.229" and versions["serde_json"] == "1.0.151"
    assert versions["base64"] == "0.22.1"


class Original:
    def __init__(self, path):
        self.path = Path(path).resolve()
        receipt = next(parent / "oracle-build.json" for parent in self.path.parents
                       if (parent / "oracle-build.json").is_file())
        self.profile = json.loads(receipt.read_text())
        validate_profile(self.profile)
        assert digest(self.path) == self.profile["library_sha256"]
        self.lib = C.CDLL(str(self.path))
        self.lib.pc_rtvi_client_original.argtypes = [
            C.c_void_p, C.c_uint64, C.c_uint64, C.c_void_p, C.c_uint64]
        self.lib.pc_rtvi_client_original.restype = C.c_uint64

    def call(self, raw, limit=MAX):
        source = Buffer(raw)
        output = Buffer(max(1024, len(raw) * 8 + 1024), fill=FILL)
        status = self.lib.pc_rtvi_client_original(source.ptr, source.size, limit,
                                                 output.ptr, output.size)
        for buffer in (source, output):
            buffer.assert_canaries()
        METRICS["original_calls"] += 1
        if status & 0x80000000:
            assert output.bytes() == bytes([FILL]) * output.size
            return dict(status=status)
        return dict(status=0, canonical_hex=output.bytes()[:status].hex())


class RtviClientNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("protocol/rtvi_client")
        cls.original = Original(os.environ["PIPECAT_RTVI_CLIENT_ORACLE"]) if os.environ.get(
            "PIPECAT_RTVI_CLIENT_ORACLE") else None
        cls.golden = json.loads(FIXTURE.read_text())
        cls.observations = {(entry["input_hex"], entry["limit"]): entry["observed"]
                            for entry in cls.golden["cases"]}

    def call(self, raw, expected=None, *, limit=None, work_size=None, envelope_size=144,
             capacity=352, observed=None, compare=True):
        source = Buffer(raw)
        work = Buffer(max(32, len(raw)) if work_size is None else work_size, fill=WORK_FILL)
        envelope = Buffer(envelope_size, fill=WORK_FILL)
        output = Buffer(capacity, fill=FILL)
        if limit is None:
            status = self.lib.pc_rtvi_client_parse(source.ptr, source.size, work.ptr, work.size,
                                                  envelope.ptr, envelope.size, output.ptr, output.size)
        else:
            status = self.lib.pc_rtvi_client_parse_with_limit(
                source.ptr, source.size, limit, work.ptr, work.size, envelope.ptr, envelope.size,
                output.ptr, output.size)
        METRICS["native_calls"] += 1
        self.assertEqual(status >> 32, 0, (raw[:140], status))
        for buffer in (source, work, envelope, output):
            buffer.assert_canaries()
        self.assertEqual(source.bytes(), raw)
        if envelope_size >= 128:
            self.assertEqual(envelope.bytes()[128:], bytes([WORK_FILL]) * (envelope_size - 128))
        if self.original and compare:
            actual = self.original.call(raw, MAX if limit is None else limit)
            if observed is not None:
                self.assertEqual(actual, observed)
            observed = actual
        if observed is None and compare:
            observed = self.observations.get((raw.hex(), MAX if limit is None else limit))
        if expected is not None:
            self.assertEqual(status, expected, (raw[:180], hex(status), hex(expected)))
        if observed is not None:
            self.assertEqual(status, observed["status"], (raw[:180], hex(status), observed))
        if status:
            self.assertEqual(output.bytes(), bytes([FILL]) * capacity)
            return status
        self.assertIsNotNone(observed, "Successful control must carry actual original canonical evidence")
        canonical = bytes.fromhex(observed["canonical_hex"])
        words = struct.unpack("<40Q", output.bytes()[:320])
        self.assertEqual(words, wanted_metadata(raw, canonical), raw[:160])
        self.assertEqual(output.bytes()[320:], bytes([FILL]) * (capacity - 320))
        if words[16] in (6, 7):
            METRICS["valid_audio_records"] += words[19]
        if words[16] == 11:
            pending = [json.loads(canonical)["data"]["tree"]["root"]]
            while pending:
                node = pending.pop()
                METRICS["recursive_nodes"] += 1
                pending.extend(node.get("children") or [])
        if self.original:
            rebuilt = reconstructed(raw, words)
            if len(rebuilt) <= MAX:
                rebuilt_result = self.original.call(rebuilt)
                self.assertEqual(rebuilt_result, observed)
                METRICS["reconstructed_commands"] += 1
        return words

    def test_01_all_twelve_variants_against_mandatory_original_corpus(self):
        corpus = self.golden
        self.assertEqual(corpus["schema"], "pipecat.hia.rtvi-client-golden.v1")
        validate_profile(corpus["oracle"])
        payload = json.dumps(corpus["cases"], sort_keys=True, separators=(",", ":")).encode()
        self.assertEqual(hashlib.sha256(payload).hexdigest(), corpus["cases_sha256"])
        self.assertGreaterEqual(len(corpus["cases"]), 2000)
        variants, errors, categories = set(), set(), set()
        for entry in corpus["cases"]:
            raw = bytes.fromhex(entry["input_hex"])
            result = self.call(raw, limit=entry["limit"], observed=entry["observed"])
            categories.add(entry["category"])
            if isinstance(result, tuple):
                variants.add(result[16])
            else:
                errors.add(result)
            METRICS["golden_cases"] += 1
        self.assertEqual(variants, set(range(1, 13)))
        self.assertTrue({JSON_ERROR, LABEL, TYPE, LIMIT, MISSING_ID, INVALID_FIELD, BASE64_ERROR} <= errors)
        self.assertTrue({"field-types", "positional", "duplicates", "file-enum",
                         "dtmf", "client-ready", "audio", "unicode", "mutated", "ui-tree"} <= categories)

    def test_02_every_metadata_capacity_and_failed_command_atomicity(self):
        raw = message("raw-audio", BASELINES[5])
        for capacity in range(320):
            self.call(raw, CAPACITY, capacity=capacity, compare=False)
            METRICS["metadata_capacities"] += 1
        for variant, data in zip(VARIANTS, BASELINES):
            raw = message(variant, data)
            self.call(raw, 0, capacity=320)
            self.call(raw, CAPACITY, capacity=319, compare=False)
        failures = [
            (message("unknown", None), JSON_ERROR),
            (message("raw-audio", {"base64Audio": "!", "sampleRate": 0, "numChannels": 0}), BASE64_ERROR),
            (message("raw-audio-batch", {"base64AudioBatch": ["!"], "sampleRate": 0, "numChannels": 0}), INVALID_FIELD),
            (message("dtmf", {"buttons": []}), INVALID_FIELD),
            (message("send-file", {"content": "", "file": {"format": "", "source": {"type": "bytes", "bytes": "!"}}}), INVALID_FIELD),
        ]
        for raw, expected in failures:
            self.call(raw, expected, capacity=0)
            self.call(raw, expected, capacity=319)
            self.call(raw, expected, capacity=352)

    def test_03_scratch_bounds_reuse_and_original_error_precedence(self):
        for variant, data in zip(VARIANTS, BASELINES):
            raw = message(variant, data)
            for size in (0, 1, 31):
                self.call(raw, WORKSPACE, work_size=size, compare=False)
            for size in (0, 1, 127):
                self.call(raw, WORKSPACE, envelope_size=size, compare=False)
        raw = message("raw-audio", {"base64Audio": base64.b64encode(bytes(128)).decode(),
                                    "sampleRate": 8000, "numChannels": 1})
        self.call(raw, WORKSPACE, work_size=32, compare=False)
        for raw, expected in [(b"not json", JSON_ERROR), (b"{}", JSON_ERROR),
                              (b'{"label":"other","type":"x"}', LABEL),
                              (b'{"label":"rtvi-ai","type":""}', TYPE)]:
            self.call(raw, expected, work_size=0, envelope_size=0, capacity=0, compare=False)
        # Size checks precede parsing, and the original missing-id check precedes
        # command dispatch/validation once a complete Envelope is available.
        self.call(b"invalid", LIMIT, limit=0, work_size=0, envelope_size=0, capacity=0)
        self.call(b'{"label":"rtvi-ai","type":"unknown","data":{}}', MISSING_ID, capacity=0)
        self.call(b'{"label":"rtvi-ai","type":"raw-audio","data":{"base64Audio":"!","sampleRate":0,"numChannels":0}}',
                  MISSING_ID, capacity=0)

    def test_04_exact_foreign_extent_and_large_audio(self):
        fixed = len(message("raw-audio", dict(base64Audio="", sampleRate=8000, numChannels=1)))
        samples = ((MAX - fixed) // 8) * 6
        pcm = bytes(samples)
        encoded = base64.b64encode(pcm).decode()
        data = dict(base64Audio=encoded, sampleRate=8000, numChannels=1)
        raw = message("raw-audio", data)
        raw += b" " * (MAX - len(raw))
        observed = dict(status=0, canonical_hex=quote(dict(type="raw-audio", data=data)).hex())
        self.assertEqual(len(raw), MAX)
        result = self.call(raw, 0, observed=observed)
        self.assertEqual(result[18], samples)
        self.call(raw, LIMIT, limit=MAX - 1, observed=dict(status=LIMIT))
        self.call(raw, 0, limit=(1 << 64) - 1, observed=observed)

    def test_05_unaligned_scratch_and_metadata(self):
        raw = message("raw-audio", BASELINES[5])
        source = Buffer(raw)
        work = Buffer(len(raw) + 2, fill=WORK_FILL)
        envelope = Buffer(130, fill=WORK_FILL)
        output = Buffer(322, fill=FILL)
        result = self.lib.pc_rtvi_client_parse(
            source.ptr, source.size, C.c_void_p(work.ptr.value + 1), len(raw),
            C.c_void_p(envelope.ptr.value + 1), 128, C.c_void_p(output.ptr.value + 1), 320)
        self.assertEqual(result, 0)
        observed = self.observations[(raw.hex(), MAX)]
        self.assertEqual(struct.unpack("<40Q", output.bytes()[1:321]),
                         wanted_metadata(raw, bytes.fromhex(observed["canonical_hex"])))
        self.assertEqual(work.bytes()[0], WORK_FILL); self.assertEqual(work.bytes()[-1], WORK_FILL)
        self.assertEqual(envelope.bytes()[0], WORK_FILL); self.assertEqual(envelope.bytes()[-1], WORK_FILL)
        self.assertEqual(output.bytes()[0], FILL); self.assertEqual(output.bytes()[-1], FILL)
        for buffer in (source, work, envelope, output):
            buffer.assert_canaries()

    def test_06_borrowed_guard_failures_leave_all_mutable_buffers_unchanged(self):
        source = Buffer(message("client-ready", None))
        work = Buffer(256, fill=WORK_FILL)
        envelope = Buffer(128, fill=WORK_FILL)
        output = Buffer(352, fill=FILL)
        original = [value.bytes() for value in (source, work, envelope, output)]
        addresses = [source.ptr, work.ptr, envelope.ptr, output.ptr]
        lengths = [source.size, work.size, envelope.size, output.size]
        for mode in (0, 1):
            def invoke(ptrs, lens):
                arguments = [ptrs[0], lens[0]]
                if mode:
                    arguments.append(MAX)
                for ptr, length in zip(ptrs[1:], lens[1:]):
                    arguments += [ptr, length]
                function = self.lib.pc_rtvi_client_parse_with_limit if mode else self.lib.pc_rtvi_client_parse
                return function(*arguments)
            for index in range(4):
                for ptr, size, expected in [(addresses[index], MAX + 1, 1),
                                             (None, 1, 2), (C.c_void_p((1 << 64) - 2), 8, 3)]:
                    p, n = list(addresses), list(lengths); p[index], n[index] = ptr, size
                    result = invoke(p, n)
                    self.assertEqual(result >> 32, expected)
                    self.assertEqual(result & 0xFFFFFFFF, 0)
                    METRICS["foreign_refusals"] += 1
            for first in range(4):
                for second in range(first + 1, 4):
                    p, n = list(addresses), list(lengths)
                    p[second] = C.c_void_p(p[first].value + 1); n[second] = 1
                    result = invoke(p, n)
                    self.assertEqual(result >> 32, 4)
                    METRICS["foreign_refusals"] += 1
        for buffer, expected in zip((source, work, envelope, output), original):
            buffer.assert_canaries(); self.assertEqual(buffer.bytes(), expected)

    def test_07_live_additional_mutations_and_native_provenance(self):
        if self.original:
            rng = random.Random(898337)
            for _ in range(3000):
                index = rng.randrange(12)
                raw = bytearray(message(VARIANTS[index], BASELINES[index]))
                for _ in range(rng.randrange(1, 4)):
                    at = rng.randrange(len(raw) + 1)
                    operation = rng.randrange(3)
                    if operation == 0:
                        raw[at:at] = bytes([rng.randrange(256)])
                    elif operation == 1 and at < len(raw):
                        del raw[at]
                    elif at < len(raw):
                        raw[at] = rng.randrange(256)
                self.call(bytes(raw))
                METRICS["mutations"] += 1
        claims = self.lib.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for name in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertFalse(claims[name])
        self.assertEqual(self.lib.hia_receipt["artifacts"]["shared"]["binary_inventory"]["unresolved_imports"], ["abort"])


def nested_paths(value, prefix=()):
    result = []
    if isinstance(value, dict):
        for key, child in value.items():
            result.append(prefix + (key,))
            result += nested_paths(child, prefix + (key,))
    elif isinstance(value, list):
        for index, child in enumerate(value):
            result.append(prefix + (index,))
            result += nested_paths(child, prefix + (index,))
    return result


def replace_path(value, path, replacement, remove=False):
    result = copy.deepcopy(value)
    parent = result
    for step in path[:-1]:
        parent = parent[step]
    last = path[-1]
    if remove:
        if isinstance(parent, dict):
            del parent[last]
        else:
            parent.pop(last)
    else:
        parent[last] = replacement
    return result


def golden_inputs():
    cases = []
    def add(raw, category, limit=MAX):
        cases.append((raw, limit, category))
    for name, data in zip(VARIANTS, BASELINES):
        add(message(name, data), "baseline")
        add(message(name, data, array=True), "baseline")
        add(message(name, data, ident=None), "envelope")
        add(message(name, data, include_data=False), "envelope")
        obj = json.loads(message(name, data))
        del obj["id"]; add(quote(obj), "envelope")
        for token in [None, False, True, 0, 1, "", "x", [], {}, ["x"], {"x": None}]:
            add(message(name, token), "field-types")
    primitive = [None, False, True, -1, -0.0, 0, 1, 1.0, 65535, 65536, 4294967295, 4294967296,
                 18446744073709551615, 18446744073709551616, "", "x", "0", [], {}, [None], ["x"], {"x": None}]
    for name, baseline in zip(VARIANTS, BASELINES):
        for path in nested_paths(baseline):
            for replacement in primitive:
                add(message(name, replace_path(baseline, path, replacement)), "field-types")
            add(message(name, replace_path(baseline, path, None, remove=True)), "field-types")
    # Struct sequence representation and trailing defaults, including nested schemas.
    positional = [
        ("client-message", ["t", None]), ("send-text", ["x", [False, True]]),
        ("send-file", ["x", ["f", None, ["bytes", "AAA=", None, None]], [True, False, {}]]),
        ("raw-audio", ["AAA=", 8000, 1]), ("raw-audio-batch", [["AAA=", ""], 8000, 1]),
        ("dtmf", [["0", {"#": None}]]), ("llm-function-call-result", ["f", "t", {}, None]),
        ("ui-event", ["e", None]), ("ui-snapshot", [BASELINES[10]["tree"]]),
        ("ui-cancel-job-group", ["j", None]),
    ]
    for name, full in positional:
        for count in range(len(full) + 2):
            data = full[:count] if count <= len(full) else full + [None]
            add(message(name, data), "positional")
            for index in range(len(data)):
                wrong = copy.deepcopy(data); wrong[index] = None
                add(message(name, wrong), "positional")
    for opts in [[], [False], [False, True], [False, True, False], [None], {},
                 {"run_immediately": None}, {"audio_response": False}, {"future": 1}]:
        add(message("send-text", ["", opts]), "positional")
    for tag in ["bytes", "url", 0, 1, 2, -1, -0.0, 0.0, 1.0, False, True, None, {}, []]:
        for sequence in (False, True):
            source = [tag, "AAA="] if sequence else {"type": tag, "bytes": "AAA=", "url": "u"}
            add(message("send-file", {"content": "", "file": {"format": "f", "source": source}}), "file-enum")
    for source in [["bytes"], ["bytes", ""], ["bytes", "", None], ["bytes", "", 0, 4294967295],
                   ["bytes", "", None, None, None], ["url"], ["url", ""], ["url", "x", None],
                   {"type": "url", "url": ""}, {"type": "bytes", "bytes": "!"}]:
        add(message("send-file", {"content": "", "file": {"format": "f", "source": source}}), "file-enum")
    for buttons in [[], ["0"], ["*"], ["#"], ["D"], [0], [None], [["0"]], [{"0": None}],
                    [{"0": 0}], [{"0": None, "1": None}], [{}], ["１"], ["\\0"]]:
        add(message("dtmf", {"buttons": buttons}), "dtmf")
    for token in [b'{"0":1,"0":null}', b'{"\\u0030":null,"0":null}',
                  b'{"0":null,"0":1}', b'{"0":null,"1":null,"1":null}']:
        add(b'{"label":"rtvi-ai","type":"dtmf","id":"","data":{"buttons":[' + token + b"]}}", "dtmf")
    for data in [None, True, [], ["v"], {"version": 3}, {"version": ""}, {"version": None},
                 {"about": ["lib"]}, {"about": ["lib", None, None, None, None]},
                 {"about": ["lib", None, None, None, None, None]}, {"about": {"library": 1}},
                 {"about": {"library": "x", "platform_details": 0}},
                 {"about": {"library": "x", "platform": 0}}]:
        add(message("client-ready", data), "client-ready")
    for variant, baseline in zip(VARIANTS, BASELINES):
        if not isinstance(baseline, dict):
            continue
        for name, value in baseline.items():
            key = quote(name)
            escaped = ('"' + "".join("\\u%04x" % ord(c) for c in name) + '"').encode()
            original = message(variant, baseline)
            raw = original.replace(b'"data":{', b'"data":{' + key + b":false,", 1)
            add(raw, "duplicates")
            raw = original[:-2] + b"," + escaped + b":false}}"
            add(raw, "duplicates")
            raw = original.replace(key + b":", escaped + b":")
            add(raw, "duplicates")
    for source in [b'{"type":"url","type":"bytes","bytes":"AAA="}',
                   b'{"type":"bytes","type":1,"url":"u"}',
                   b'{"type":1,"type":0,"bytes":"AAA="}']:
        add(b'{"label":"rtvi-ai","type":"send-file","id":"","data":{"content":"","file":{"format":"f","source":'
            + source + b"}}}", "duplicates")
    for spelling in [b'"AAA="', b'"\\u0041\\u0041\\u0041\\u003d"', b'"AA\\u0041="',
                     b'"//8="', b'"\\/\\/8="', b'"AAB="', b'"AA=="', b'"AAA"', b'"AA A="', b'""', b'"\\n"']:
        for rate, channels in [(8000, 1), (0, 0), (8000, 2)]:
            add(b'{"label":"rtvi-ai","type":"raw-audio","id":"","data":{"base64Audio":'
                + spelling + b',"sampleRate":' + str(rate).encode() + b',"numChannels":' + str(channels).encode() + b"}}", "audio")
    rng = random.Random(662978)
    for _ in range(600):
        channels = rng.choice([1, 2, 4, 7, 65535])
        rate = rng.choice([1, 8000, 16000, 48000, 4294967295])
        size = 2 * channels * rng.randrange(4) if channels < 100 else 0
        chunks = [base64.b64encode(rng.randbytes(size)).decode() for _ in range(rng.randrange(1, 5))]
        add(message("raw-audio", dict(base64Audio=chunks[0], sampleRate=rate, numChannels=channels)), "audio")
        add(message("raw-audio-batch", dict(base64AudioBatch=chunks, sampleRate=rate, numChannels=channels)), "audio")
    for text in ["", "\0", "é", "中文", "🦀", "\u2028\u2029", "\"\\/\n"]:
        for variant, field in [("send-text", "content"), ("client-message", "t"), ("ui-event", "event"),
                               ("ui-cancel-job-group", "job_id")]:
            add(message(variant, {field: text}), "unicode")
            raw = json.dumps(dict(label="rtvi-ai", type=variant, id="", data={field: text}),
                             ensure_ascii=True, separators=(",", ":")).encode()
            add(raw, "unicode")
    for depth in [0, 1, 2, 10, 30, 59, 60, 61, 62, 63, 64]:
        node = {"ref": "n", "role": "button", "state": ["checked"], "level": 1}
        for _ in range(depth):
            node = {"ref": "n", "role": "group", "children": [node]}
        add(message("ui-snapshot", {"tree": {"root": node, "captured_at": 18446744073709551615}}), "ui-tree")
    for value in [0, 1, -1, -0.0, 1.0, 18446744073709551615, 18446744073709551616]:
        tree = {"root": {"ref": "r", "role": "x", "extra": {"nested": True}},
                "captured_at": value, "selection": {"ref": "r", "text": "t",
                                                   "start_offset": value, "end_offset": value},
                "extra": [1, None, "x"]}
        add(message("ui-snapshot", {"tree": tree}), "ui-tree")
    for raw, category in [
        (b'{"label":"other","type":"x","id":""}', "envelope"),
        (b'{"label":"rtvi-ai","type":"","id":""}', "envelope"),
        (b'{"label":"rtvi-ai","type":"unknown","id":""}', "envelope"),
        (b'{"label":"rtvi-ai","type":"client-ready","id":"","future":["\\ud800","\xff",1e9999]}', "envelope"),
        (b'{"label":"rtvi-ai","type":"client-ready","id":"","data":{"version":1e9999}}', "envelope"),
    ]:
        add(raw, category)
    raw = message("client-ready", None)
    for limit in [0, len(raw) - 1, len(raw), MAX, (1 << 64) - 1]:
        add(raw, "limits", limit)
    add(b"invalid", "limits", 0)
    rng = random.Random(218194)
    for _ in range(600):
        index = rng.randrange(12)
        raw = bytearray(message(VARIANTS[index], BASELINES[index]))
        for _ in range(rng.randrange(1, 4)):
            at = rng.randrange(len(raw) + 1)
            operation = rng.randrange(3)
            if operation == 0:
                raw[at:at] = bytes([rng.randrange(256)])
            elif operation == 1 and at < len(raw):
                del raw[at]
            elif at < len(raw):
                raw[at] = rng.randrange(256)
        add(bytes(raw), "mutated")
    unique = {}
    for raw, limit, category in cases:
        unique.setdefault((raw, limit), (raw, limit, category))
    return list(unique.values())


def write_golden(original):
    records = []
    for raw, limit, category in golden_inputs():
        observed = original.call(raw, limit)
        if observed["status"] == 0:
            canonical = bytes.fromhex(observed["canonical_hex"])
            words = wanted_metadata(raw, canonical)
            rebuilt = reconstructed(raw, words)
            assert original.call(rebuilt) == observed, (category, raw, rebuilt, observed)
        records.append(dict(input_hex=raw.hex(), limit=limit, category=category, observed=observed))
    payload = json.dumps(records, sort_keys=True, separators=(",", ":")).encode()
    corpus = dict(schema="pipecat.hia.rtvi-client-golden.v1",
                  oracle=original.profile, cases_sha256=hashlib.sha256(payload).hexdigest(), cases=records)
    FIXTURE.write_text(json.dumps(corpus, indent=2, sort_keys=True) + "\n")
    print(json.dumps(dict(status="GOLDEN_WRITTEN", cases=len(records),
                          cases_sha256=corpus["cases_sha256"], path=str(FIXTURE))))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report")
    parser.add_argument("--oracle")
    parser.add_argument("--write-golden", action="store_true")
    args = parser.parse_args()
    if args.oracle:
        os.environ["PIPECAT_RTVI_CLIENT_ORACLE"] = args.oracle
    if args.write_golden:
        if not os.environ.get("PIPECAT_RTVI_CLIENT_ORACLE"):
            parser.error("--write-golden requires an original-source oracle")
        write_golden(Original(os.environ["PIPECAT_RTVI_CLIENT_ORACLE"]))
        return
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(RtviClientNativeTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    lib = getattr(RtviClientNativeTests, "lib", None)
    original = getattr(RtviClientNativeTests, "original", None)
    report = dict(schema="pipecat.hia.rtvi-client-tests.v1",
                  status="PASS" if result.wasSuccessful() else "FAIL",
                  tests=result.testsRun, skips=len(result.skipped),
                  failures=len(result.failures), errors=len(result.errors),
                  metrics=METRICS, live_original=original is not None,
                  original_profile=original.profile if original else None,
                  fixture_sha256=digest(FIXTURE),
                  source_sha256=digest(ROOT / "hia/protocol/rtvi_client.hia"),
                  abi_sha256=digest(ROOT / "hia/protocol/rtvi_client.abi.json"),
                  module=lib.hia_receipt if lib else None)
    if args.report:
        Path(args.report).write_text(json.dumps(report, indent=2) + "\n")
    print(json.dumps({key: value for key, value in report.items() if key not in (
        "module", "original_profile")}, sort_keys=True))
    raise SystemExit(0 if result.wasSuccessful() else 1)


if __name__ == "__main__":
    main()



