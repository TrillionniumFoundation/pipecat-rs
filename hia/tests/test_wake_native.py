"""Native WakePhrase qualification against mandatory original-Rust evidence."""
from __future__ import annotations

import bisect
import ctypes as C
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import random
import re
import struct
import unittest

from native import load_module
from test_turns_native import Guarded, WHITESPACE, U64_MAX


ROOT = Path(__file__).resolve().parents[2]
DATA = json.loads((ROOT / "hia/turns/data/unicode16.json").read_text())
RANGES = DATA["word_ranges"]
STARTS = [a for a, _ in RANGES]
FOLDS = dict(DATA["simple_fold"])
SPACES = WHITESPACE | set(range(28, 32))
SPACE_PATTERN = "[" + "".join(re.escape(chr(c)) for c in sorted(SPACES)) + "]*"
STATE_ERROR, ARG_ERROR, CAPACITY_ERROR, UTF8_ERROR = range(0x80000001, 0x80000005)
DAY = 86_400_000_000_000
MS = 1_000_000


def word(cp):
    index = bisect.bisect_right(STARTS, cp) - 1
    return index >= 0 and cp <= RANGES[index][1]


def fold(text):
    return "".join(chr(FOLDS.get(ord(c), ord(c))) for c in text)


def pack_phrases(phrases):
    raw = [p.encode() if isinstance(p, str) else bytes(p) for p in phrases]
    return struct.pack("<Q", len(raw)) + b"".join(struct.pack("<Q", len(p)) + p for p in raw)


class ReferenceWake:
    """Independent string/regex model of the original one-gate state machine."""
    def __init__(self, phrases, timeout=100 * MS, single=False, interruptions=True):
        self.phrases = phrases
        self.timeout, self.single, self.interruptions = timeout, single, interruptions
        self.now, self.deadline, self.accumulated = 0, None, ""
        separators = "[" + "".join(re.escape(chr(c)) for c in sorted(SPACES)) + "]+"
        self.patterns = [re.compile(SPACE_PATTERN.join(re.escape(fold(w))
                         for w in re.split(separators, phrase) if w)) for phrase in phrases]

    def advance(self, now):
        self.now = max(self.now, now)
        if self.deadline is not None and self.now >= self.deadline:
            self.deadline, self.accumulated = None, ""
            return 64
        return 0

    def arm(self):
        self.deadline = min(U64_MAX, self.now + self.timeout)
        self.accumulated = ""

    def notify_started(self, now):
        self.now = max(self.now, now)
        if self.deadline is not None and not self.single:
            self.arm()

    def process(self, event, text, now):
        events = self.advance(now)
        if self.deadline is not None:
            if not self.single and event in (1, 2, 8, 9):
                self.arm()
            return events
        if event != 2:
            return events | 16
        filtered = "".join(c for c in text if word(ord(c)) or ord(c) in SPACES)
        self.accumulated = (self.accumulated + " " + filtered)[-250:].replace("İ", "i").replace("ı", "i")
        folded = fold(self.accumulated)
        for index, pattern in enumerate(self.patterns):
            previous = False
            for start, char in enumerate(self.accumulated):
                current = word(ord(char))
                boundary, previous = current != previous, current
                if not boundary:
                    continue
                match = pattern.match(folded, start)
                if match:
                    end = match.end()
                    before = end > 0 and word(ord(self.accumulated[end - 1]))
                    after = end < len(self.accumulated) and word(ord(self.accumulated[end]))
                    if before != after:
                        self.arm()
                        return events | 35 | (4 if self.interruptions else 0) | ((index + 1) << 8)
        return events | 24

    def reset(self):
        self.now, self.deadline, self.accumulated = 0, None, ""


class RustOracle:
    def __init__(self, path):
        self.path = Path(path)
        receipt = json.loads(self.path.with_name("receipt.json").read_text())
        if receipt["schema"] != "pipecat.hia.wake_oracle.v1":
            raise ValueError("unexpected oracle receipt")
        if hashlib.sha256(self.path.read_bytes()).hexdigest() != receipt["artifact_sha256"]:
            raise ValueError("oracle artifact differs from receipt")
        source = ROOT / "rust/crates/pipecat-turns/src/strategies.rs"
        if hashlib.sha256(source.read_bytes()).hexdigest() != receipt["original_source_sha256"]:
            raise ValueError("oracle does not match original strategy source")
        for key, relative in (("adapter_sha256", "hia/tests/wake_oracle.rs"),
                              ("cargo_lock_sha256", "rust/Cargo.lock"),
                              ("unicode_data_sha256", "hia/turns/data/unicode16.json"),
                              ("regex_size_profile_sha256", "hia/turns/data/regex_size_profile.json")):
            if hashlib.sha256((ROOT / relative).read_bytes()).hexdigest() != receipt[key]:
                raise ValueError("oracle receipt differs from current " + relative)
        self.receipt = receipt
        self.module = C.CDLL(str(path))
        signatures = {
            "wake_oracle_init": ([C.c_void_p, C.c_size_t, C.c_uint64, C.c_bool, C.c_bool], C.c_void_p),
            "wake_oracle_drop": ([C.c_void_p], None),
            "wake_oracle_process": ([C.c_void_p, C.c_uint32, C.c_void_p, C.c_size_t, C.c_uint64], C.c_uint32),
            "wake_oracle_advance": ([C.c_void_p, C.c_uint64], C.c_uint32),
            "wake_oracle_started": ([C.c_void_p, C.c_uint64], None),
            "wake_oracle_stopped": ([C.c_void_p], None),
            "wake_oracle_reset": ([C.c_void_p], None),
            "wake_oracle_state": ([C.c_void_p, C.POINTER(C.c_uint64), C.c_void_p], C.c_uint32),
            "wake_oracle_unicode": ([C.c_uint32, C.c_uint32, C.POINTER(C.c_uint64)], None),
            "wake_oracle_regex_cost": ([C.c_void_p, C.c_size_t], C.c_uint64),
        }
        for name, (args, result) in signatures.items():
            fn = getattr(self.module, name)
            fn.argtypes, fn.restype = args, result

    def init(self, phrases, timeout, single, interruptions):
        raw = Guarded(pack_phrases(phrases))
        return self.module.wake_oracle_init(*raw.args, timeout, single, interruptions)

    def state(self, handle):
        words = (C.c_uint64 * 4)()
        text = C.create_string_buffer(1000)
        size = self.module.wake_oracle_state(handle, words, text)
        return tuple(words), text.raw[:size].decode()


class GoldenOriginal:
    """Mandatory original observations; missing or stale evidence is an error."""
    def __init__(self):
        path = ROOT / "hia/tests/data/wake_original_golden.json"
        self.receipt = json.loads(path.with_suffix(".receipt.json").read_text())
        if self.receipt["schema"] != "pipecat.hia.wake_original_golden.v1":
            raise ValueError("unexpected original golden receipt")
        if hashlib.sha256(path.read_bytes()).hexdigest() != self.receipt["observations_sha256"]:
            raise ValueError("original golden observations differ from their receipt")
        required = {"rust/crates/pipecat-turns/src/strategies.rs", "rust/Cargo.lock",
                    "hia/tests/wake_oracle.rs", "hia/tests/generate_wake_golden.py",
                    "hia/turns/data/unicode16.json", "hia/turns/data/regex_size_profile.json",
                    "hia/turns/generate_wake_unicode.py"}
        if set(self.receipt["source_hashes"]) != required:
            raise ValueError("original golden source bindings are incomplete")
        for relative, expected in self.receipt["source_hashes"].items():
            if hashlib.sha256((ROOT / relative).read_bytes()).hexdigest() != expected:
                raise ValueError("stale original golden evidence for " + relative)
        for key, relative in (("original_source_sha256", "rust/crates/pipecat-turns/src/strategies.rs"),
                              ("adapter_sha256", "hia/tests/wake_oracle.rs"),
                              ("cargo_lock_sha256", "rust/Cargo.lock"),
                              ("unicode_data_sha256", "hia/turns/data/unicode16.json"),
                              ("regex_size_profile_sha256", "hia/turns/data/regex_size_profile.json")):
            if self.receipt["oracle"][key] != self.receipt["source_hashes"][relative]:
                raise ValueError("original oracle and golden receipt disagree on " + relative)
        self.data = json.loads(path.read_text())
        if self.data["schema"] != "pipecat.hia.wake_original_observations.v1":
            raise ValueError("unexpected original observation schema")


class WakeNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("turns/wake")
        cls.golden = GoldenOriginal()
        oracle = os.environ.get("PIPECAT_WAKE_ORACLE")
        cls.oracle = RustOracle(oracle) if oracle else None
        path = ROOT / "hia/turns/generate_wake_unicode.py"
        spec = importlib.util.spec_from_file_location("wake_unicode_generator", path)
        cls.generator = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(cls.generator)

    def state(self, phrases=None, timeout=100 * MS, single=False, interruptions=True):
        phrases = ["hey pipecat"] if phrases is None else phrases
        state = Guarded(2080 + 3032 * len(phrases) + 17)
        source = Guarded(pack_phrases(phrases))
        self.assertEqual(self.module.pc_wake_init(*state.args, *source.args, timeout, single, interruptions), 0)
        source.check(self, unchanged=True)
        model = ReferenceWake(phrases, timeout, single, interruptions)
        self.inspect(state, model)
        for index, phrase in enumerate(phrases):
            output = Guarded(len(phrase.encode()) + 7)
            before = state.storage.raw
            self.assertEqual(self.module.pc_wake_phrase(*state.args, index, *output.args), len(phrase.encode()))
            self.assertEqual(output.bytes(), phrase.encode() + b"\xcd" * 7)
            self.assertEqual(state.storage.raw, before)
            output.check(self)
        return state, model

    def inspect(self, state, model):
        raw = state.bytes()
        self.assertEqual(raw[:8], b"HIWAKE01")
        timeout, flags, now, active, deadline, length, count, head, reserved = struct.unpack_from("<9Q", raw, 8)
        self.assertEqual((timeout, flags, now, active, length, count, reserved),
                         (model.timeout, int(model.single) | (2 if model.interruptions else 0), model.now,
                          int(model.deadline is not None), len(model.accumulated), len(model.phrases), 0))
        self.assertLess(head, 250)
        if active:
            self.assertEqual(deadline, model.deadline)
        codepoints = struct.unpack_from("<250Q", raw, 80)
        self.assertEqual("".join(chr(codepoints[(head + i) % 250]) for i in range(length)), model.accumulated)
        self.assertEqual(raw[-17:], b"\xcd" * 17)
        state.check(self)
        output = Guarded(23)
        before = state.storage.raw
        self.assertEqual(self.module.pc_wake_deadline(*state.args, *output.args), 0)
        self.assertEqual(output.bytes(), struct.pack("<2Q", active, model.deadline or 0) + b"\xcd" * 7)
        self.assertEqual(state.storage.raw, before)
        output.check(self)

    def step(self, state, model, event, text="", now=0):
        source = Guarded(text.encode())
        actual = self.module.pc_wake_process(*state.args, event, *source.args, now)
        expected = model.process(event, text, now)
        self.assertEqual(actual, expected, (event, text, now, model.phrases))
        source.check(self, unchanged=True)
        self.inspect(state, model)
        return actual

    def advance(self, state, model, now):
        result = self.module.pc_wake_advance(*state.args, now)
        self.assertEqual(result, model.advance(now))
        self.inspect(state, model)
        return result

    def notify(self, state, model, now):
        self.assertEqual(self.module.pc_wake_notify_started(*state.args, now), 0)
        model.notify_started(now)
        self.inspect(state, model)

    def test_original_wake_source_mapped_fixtures(self):
        fixture = json.loads((ROOT / "rust/crates/pipecat-turns/tests/fixtures/user_strategies.json").read_text())
        events = {"vad_start": 1, "final": 2, "interim": 3, "user_speaking": 8, "bot_speaking": 9}
        checked = 0
        for case in fixture["start_cases"]:
            if case["strategy"] != "wake":
                continue
            checked += 1
            state, model = self.state(timeout=case["timeout_ms"] * MS, single=case["single_activation"])
            for step in case["steps"]:
                with self.subTest(case=case["name"], step=step):
                    now = step.get("ms", 0) * MS
                    result = (self.advance(state, model, now) if step["frame"] == "advance"
                              else self.step(state, model, events[step["frame"]], step.get("text", ""), now))
                    self.assertEqual(bool(result & 1), step["start"])
                    self.assertEqual(bool(result & 8), step.get("reset", False))
                    self.assertEqual(bool(result & 32), step.get("event") == "detected")
                    self.assertEqual(bool(result & 64), step.get("event") == "timeout")
                    if step.get("notify_start"):
                        self.notify(state, model, now)
        self.assertEqual(checked, 2)

    def test_unicode_case_equivalence_and_actual_word_boundaries(self):
        cases = [
            ("hey pipecat", "HEYPIPEcat", True), ("cat", "scatter", False),
            ("cat", "cat2", False), ("cat", "cat_", False), ("cat", "cat!", True),
            ("cat", "cat\u0301", True), ("k", "K", True), ("s", "ſ", True),
            ("i", "İ", True), ("i", "ı", True), ("İ", "I", True),
            ("ß", "ẞ", True), ("straße", "STRASSE", False),
            ("σ", "ς", True), ("\u0345", "Ι", True), ("Ι", "ι", True),
            ("世界", "世界", True), ("世界", "你好世界", False),
            ("hello", "😀hello😀", True), ("hey, cat", "hey, cat", False),
            ("!!!", "!!!", False), ("_cat", "_CAT", True),
        ]
        for phrase, text, matches in cases:
            with self.subTest(phrase=phrase, text=text):
                state, model = self.state([phrase])
                self.assertEqual(bool(self.step(state, model, 2, text) & 1), matches)

    def test_every_separator_and_optional_spaces(self):
        for cp in SPACES:
            state, model = self.state(["hey" + chr(cp) + "cat"])
            self.assertEqual(self.step(state, model, 2, "heycat"), 0x127)
            state, model = self.state(["hey cat"])
            self.assertEqual(self.step(state, model, 2, "hey" + chr(cp) * 3 + "cat"), 0x127)
        state, model = self.state([" \t hey \u3000 cat \n"])
        self.assertEqual(self.step(state, model, 2, "HEY-CAT"), 0x127)

    def test_phrase_priority_and_original_phrase_bytes(self):
        state, model = self.state([" later ", "earlier", "LATER"], interruptions=False)
        self.assertEqual(self.step(state, model, 2, "earlier later"), 0x123)
        state, model = self.state(["not here", "hello"])
        self.assertEqual(self.step(state, model, 2, "hello"), 0x227)

    def test_cross_frame_accumulation_and_exact_250_character_tail(self):
        state, model = self.state()
        self.assertEqual(self.step(state, model, 2, "Hey,"), 24)
        self.assertEqual(self.step(state, model, 3, "pipecat"), 16)
        self.assertEqual(model.accumulated, " Hey")
        self.assertEqual(self.step(state, model, 2, "pipecat!"), 0x127)
        state, model = self.state(["a" * 250])
        self.assertEqual(self.step(state, model, 2, "x" + "a" * 250), 0x127)
        state, model = self.state(["never matches"])
        for i in range(70):
            self.step(state, model, 2, "世界" + str(i) + "!" * i)
        self.assertEqual(len(model.accumulated), 250)
        self.assertNotEqual(struct.unpack_from("<Q", state.bytes(), 64)[0], 0)

    def test_keepalive_event_set_and_fixed_single_activation(self):
        for single in (False, True):
            for event in range(10):
                state, model = self.state(single=single)
                self.step(state, model, 2, "hey pipecat", 0)
                self.assertEqual(self.step(state, model, event, "", 90 * MS), 0)
                expected = 190 * MS if not single and event in (1, 2, 8, 9) else 100 * MS
                self.assertEqual(model.deadline, expected)
                self.assertEqual(self.advance(state, model, expected - 1), 0)
                self.assertEqual(self.advance(state, model, expected), 64)
                self.assertEqual(self.advance(state, model, expected + 1), 0)

    def test_timeout_precedes_redetection_and_turn_start_can_refresh_unpolled_deadline(self):
        state, model = self.state()
        self.step(state, model, 2, "hey pipecat", 0)
        self.assertEqual(self.step(state, model, 2, "hey pipecat", 100 * MS), 0x167)
        self.notify(state, model, 400 * MS)
        self.assertEqual(model.deadline, 500 * MS)
        before = state.storage.raw
        self.assertEqual(self.module.pc_wake_notify_stopped(*state.args), 0)
        self.assertEqual(state.storage.raw, before)
        self.assertEqual(self.advance(state, model, 499 * MS), 0)
        self.assertEqual(self.advance(state, model, 500 * MS), 64)

    def test_reset_backward_time_and_saturating_clock_profile(self):
        state, model = self.state(timeout=10)
        self.step(state, model, 2, "hey pipecat", 100)
        self.step(state, model, 0, "", 1)
        self.assertEqual(model.now, 100)
        self.assertEqual(self.module.pc_wake_reset(*state.args), 0)
        model.reset()
        self.inspect(state, model)
        self.step(state, model, 2, "hey pipecat", U64_MAX - 3)
        self.assertEqual(model.deadline, U64_MAX)
        self.assertEqual(self.advance(state, model, U64_MAX), 64)

    def test_maximum_phrase_count_and_four_byte_unicode_configuration(self):
        phrases = ["phrase" + str(i) for i in range(63)] + ["𠀀" * 250]
        state, model = self.state(phrases, timeout=DAY)
        self.assertEqual(self.step(state, model, 2, phrases[-1]), 0x4027)

    def test_invalid_inputs_state_and_capacity_preserve_bytes(self):
        state, model = self.state()
        before = state.storage.raw
        invalid = [b"", bytes(7), pack_phrases([]), pack_phrases(["a"] * 65),
                   pack_phrases([""]), pack_phrases([" \u3000\x1c"]), pack_phrases(["a" * 251]),
                   pack_phrases(["a" * 1001]), pack_phrases(["a"]) + b"x", struct.pack("<2Q", 1, 1000)]
        for raw in invalid:
            source = Guarded(raw)
            self.assertEqual(self.module.pc_wake_init(*state.args, *source.args, MS, False, True), ARG_ERROR)
            self.assertEqual(state.storage.raw, before)
            source.check(self, unchanged=True)
        source = Guarded(pack_phrases(["a"]))
        for timeout in (0, DAY + 1, U64_MAX):
            self.assertEqual(self.module.pc_wake_init(*state.args, *source.args, timeout, False, True), ARG_ERROR)
            self.assertEqual(state.storage.raw, before)
        short = Guarded(2080 + 3032 - 1)
        self.assertEqual(self.module.pc_wake_init(*short.args, *source.args, MS, False, True), CAPACITY_ERROR)
        short.check(self, unchanged=True)
        for bad in (b"\xff", b"\xc0\xaf", b"\xed\xa0\x80", b"\xf4\x90\x80\x80", b"\xe2\x82"):
            phrase = Guarded(pack_phrases([bad]))
            text = Guarded(bad)
            self.assertEqual(self.module.pc_wake_init(*state.args, *phrase.args, MS, False, True), UTF8_ERROR)
            self.assertEqual(self.module.pc_wake_process(*state.args, 2, *text.args, MS), UTF8_ERROR)
            self.assertEqual(state.storage.raw, before)
            phrase.check(self, unchanged=True)
            text.check(self, unchanged=True)
        empty = Guarded(b"")
        self.assertEqual(self.module.pc_wake_process(*state.args, 10, *empty.args, MS), ARG_ERROR)
        output = Guarded(15)
        self.assertEqual(self.module.pc_wake_deadline(*state.args, *output.args), CAPACITY_ERROR)
        self.assertEqual(self.module.pc_wake_phrase(*state.args, 1, *output.args), ARG_ERROR)
        too_small = Guarded(2)
        self.assertEqual(self.module.pc_wake_phrase(*state.args, 0, *too_small.args), CAPACITY_ERROR)
        output.check(self, unchanged=True)
        too_small.check(self, unchanged=True)
        self.assertEqual(state.storage.raw, before)
        mutations = [(0, 0), (8, 0), (8, DAY + 1), (16, 4), (32, 2), (48, 251),
                     (56, 0), (56, 65), (64, 250), (72, 1), (2080, 1001),
                     (2088, 0), (2096, 251), (2104, 1), (3112, 0x110000), (3112, 0xD800)]
        for offset, value in mutations:
            raw = bytearray(state.bytes())
            struct.pack_into("<Q", raw, offset, value)
            bad_state = Guarded(raw)
            for call in (lambda: self.module.pc_wake_advance(*bad_state.args, MS),
                         lambda: self.module.pc_wake_process(*bad_state.args, 2, *empty.args, MS),
                         lambda: self.module.pc_wake_reset(*bad_state.args),
                         lambda: self.module.pc_wake_notify_started(*bad_state.args, MS)):
                self.assertEqual(call(), STATE_ERROR, (offset, value))
                bad_state.check(self, unchanged=True)

    def test_foreign_alias_extent_and_null_rejection(self):
        state, _ = self.state()
        before = state.storage.raw
        self.assertEqual(self.module.pc_wake_process(*state.args, 2, state.pointer + 80, 4, 0), 4 << 32)
        self.assertEqual(self.module.pc_wake_deadline(*state.args, state.pointer + 8, 16), 4 << 32)
        self.assertEqual(self.module.pc_wake_phrase(*state.args, 0, state.pointer + 80, 20), 4 << 32)
        self.assertEqual(self.module.pc_wake_reset(None, state.size), 2 << 32)
        self.assertEqual(self.module.pc_wake_reset(state.pointer, 1_048_577), 1 << 32)
        self.assertEqual(self.module.pc_wake_reset(U64_MAX - 4, state.size), 3 << 32)
        self.assertEqual(state.storage.raw, before)

    def test_random_traces_against_independent_string_regex_model(self):
        rng = random.Random(0x57414B45)
        phrase_sets = [["hey cat"], ["world", "hello"], ["k", "i", "ß", "\u0345"], ["世界", "_go"], ["!!!"]]
        texts = ["", "hey", "cat", "HEY-CAT", "hello world", "partial", "\u3000", "İ", "K", "ẞ", "Ι", "世界", "go_", "a" * 500]
        for _ in range(50):
            state, model = self.state(rng.choice(phrase_sets), rng.randrange(1, 100), bool(rng.randrange(2)), bool(rng.randrange(2)))
            now = 0
            for _ in range(100):
                now = max(0, now + rng.randrange(-10, 20))
                operation = rng.randrange(14)
                if operation < 10:
                    self.step(state, model, operation, rng.choice(texts), now)
                elif operation == 10:
                    self.advance(state, model, now)
                elif operation == 11:
                    self.notify(state, model, now)
                elif operation == 12:
                    self.assertEqual(self.module.pc_wake_notify_stopped(*state.args), 0)
                else:
                    self.assertEqual(self.module.pc_wake_reset(*state.args), 0)
                    model.reset()
                self.inspect(state, model)

    def test_generated_unicode_module_is_reproducible(self):
        self.assertEqual(self.generator.generate(), (ROOT / "hia/turns/wake_unicode.hia").read_text())

    def test_every_unicode_codepoint_against_actual_pinned_regex(self):
        records = (C.c_uint64 * (4096 * 2))() if self.oracle else None
        blocks = self.golden.data["unicode_blocks"]
        self.assertEqual(len(blocks), 272)
        expected_start = 0
        for start, count, expected_digest in blocks:
            self.assertEqual(start, expected_start)
            self.assertEqual(count, min(4096, 0x110000 - start))
            expected_start += count
            if self.oracle:
                self.oracle.module.wake_oracle_unicode(start, count, records)
            native = bytearray()
            for offset in range(count):
                cp = start + offset
                word_value = int(self.module.pc_wake_word_char(cp))
                folded = self.module.pc_wake_simple_fold(cp)
                native += struct.pack("<QQ", word_value, folded)
                if self.oracle:
                    self.assertEqual(word_value, records[offset * 2], hex(cp))
                    self.assertEqual(folded, records[offset * 2 + 1], hex(cp))
            self.assertEqual(hashlib.sha256(native).hexdigest(), expected_digest, hex(start))
        self.assertEqual(expected_start, 0x110000)

    def test_actual_original_rust_sequences_and_configuration_admission(self):
        cases = self.golden.data["sequences"]
        self.assertEqual(len(cases), 22)
        observed_steps = 0
        for case in cases:
            phrases, timeout = case["phrases"], case["timeout"]
            single, interruptions = case["single"], case["interruptions"]
            handle = self.oracle.init(phrases, timeout, single, interruptions) if self.oracle else None
            if self.oracle:
                self.assertEqual(bool(handle), case["admitted"], phrases)
            if not case["admitted"]:
                state = Guarded(2080 + 3032 * len(phrases))
                source = Guarded(pack_phrases(phrases))
                self.assertEqual(self.module.pc_wake_init(*state.args, *source.args, timeout, single, interruptions),
                                 ARG_ERROR, ("original rejected configuration", phrases))
                state.check(self, unchanged=True)
                source.check(self, unchanged=True)
                self.assertEqual(case["steps"], [])
                continue
            try:
                state, model = self.state(phrases, timeout, single, interruptions)
                self.assertEqual(len(case["steps"]), 300)
                for operation, text, now, expected, words, accumulated in case["steps"]:
                    observed_steps += 1
                    if operation < 10:
                        source = Guarded(text.encode())
                        actual = self.step(state, model, operation, text, now)
                        self.assertEqual(actual, expected, (phrases, operation, text, now))
                        if self.oracle:
                            self.assertEqual(self.oracle.module.wake_oracle_process(handle, operation, *source.args, now), expected)
                    elif operation == 10:
                        self.assertEqual(self.advance(state, model, now), expected)
                        if self.oracle:
                            self.assertEqual(self.oracle.module.wake_oracle_advance(handle, now), expected)
                    elif operation == 11:
                        self.notify(state, model, now)
                        if self.oracle:
                            self.oracle.module.wake_oracle_started(handle, now)
                    elif operation == 12:
                        self.assertEqual(self.module.pc_wake_notify_stopped(*state.args), 0)
                        if self.oracle:
                            self.oracle.module.wake_oracle_stopped(handle)
                    else:
                        self.assertEqual(self.module.pc_wake_reset(*state.args), 0)
                        model.reset()
                        if self.oracle:
                            self.oracle.module.wake_oracle_reset(handle)
                    self.inspect(state, model)
                    self.assertEqual(tuple(words), (model.now, int(model.deadline is not None), model.deadline or 0, len(model.accumulated)))
                    self.assertEqual(accumulated, model.accumulated)
                    if self.oracle:
                        self.assertEqual(self.oracle.state(handle), (tuple(words), accumulated))
            finally:
                if handle:
                    self.oracle.module.wake_oracle_drop(handle)
        self.assertEqual(observed_steps, self.golden.receipt["counts"]["sequence_operations"])

    def test_regex_compiler_size_admission_boundaries(self):
        # Exactly 65,536 bytes in the original 64-bit reverse NFA builder.
        admitted = "界" + ("a " * 81 + "a" * 6)[1:]
        self.state([admitted])
        for phrase in ("!" + admitted, "a " * 81 + "a" * 7, "a " * 82 + "a", "Σ " * 71 + "Σ", "\u0345" * 195):
            state = Guarded(5112)
            source = Guarded(pack_phrases([phrase]))
            self.assertEqual(self.module.pc_wake_init(*state.args, *source.args, 50, False, True), ARG_ERROR)
            state.check(self, unchanged=True)
            source.check(self, unchanged=True)
        for phrase in ("a " * 81 + "a", "Σ " * 70 + "Σ", "\u0345" * 194):
            self.state([phrase])

    def test_all_reachable_cache_corrections_against_actual_regex_compiler(self):
        classes, _, gap_id, profiles = self.generator.cache_profiles(tuple(map(tuple, DATA["simple_fold"])))
        class_costs = {(cp, offset): (forward, reverse) for cp, offset, forward, reverse in self.golden.data["cache_classes"]}
        gap_costs = {offset: (forward, reverse) for offset, forward, reverse in self.golden.data["cache_spaces"]}
        expected_keys = {(cp, offset) for cp, profile in classes for offset, _ in profiles[profile]}
        self.assertEqual(set(class_costs), expected_keys)
        self.assertEqual(set(gap_costs), {offset for offset, _ in profiles[gap_id]})
        self.assertEqual(len(class_costs), 1669)
        self.assertEqual(len(gap_costs), 58)

        def live_cost(pattern):
            source = Guarded(pattern.encode())
            packed = self.oracle.module.wake_oracle_regex_cost(*source.args)
            source.check(self, unchanged=True)
            return packed >> 32, packed & 0xFFFFFFFF

        for cp, profile in classes:
            self.assertEqual(self.module.pc_wake_cache_profile(cp), profile, hex(cp))
            baseline = self.module.pc_wake_literal_cost(cp)
            for offset, extra in profiles[profile]:
                self.assertEqual(self.module.pc_wake_cache_extra(profile, offset), extra, (hex(cp), offset))
                padding = offset - 3
                expected = 176 + 32 * padding + baseline + 32 * extra
                self.assertEqual(expected, class_costs[cp, offset][1], (hex(cp), offset))
                if self.oracle:
                    pattern = "(?i)^(?:" + re.escape(chr(cp)) + ")(?-i:!{" + str(padding) + "})"
                    self.assertEqual(live_cost(pattern), class_costs[cp, offset], (hex(cp), offset))
        for offset, extra in profiles[gap_id]:
            self.assertEqual(self.module.pc_wake_gap_extra(offset), extra, offset)
            padding = offset - 4
            self.assertEqual(176 + 32 * padding + 720 + 32 * extra, gap_costs[offset][1], offset)
            if self.oracle:
                pattern = r"(?i)^[\s\x1c-\x1f]*(?-i:!{" + str(padding) + "})"
                self.assertEqual(live_cost(pattern), gap_costs[offset], offset)
        for profile, corrections in enumerate(profiles):
            expected = dict(corrections)
            for offset in range(3, 2048):
                self.assertEqual(self.module.pc_wake_cache_extra(profile, offset), expected.get(offset, 0),
                                 (profile, offset))

    def test_all_literal_class_costs_against_actual_regex_compiler(self):
        def live_cost(pattern):
            source = Guarded(pattern.encode())
            packed = self.oracle.module.wake_oracle_regex_cost(*source.args)
            source.check(self, unchanged=True)
            return packed >> 32, packed & 0xFFFFFFFF

        bases = self.golden.data["base_costs"]
        self.assertEqual([(f, r) for pattern, f, r in bases], [(160, 176), (160 + 464, 176 + 720)])
        if self.oracle:
            for pattern, forward, reverse in bases:
                self.assertEqual(live_cost(pattern), (forward, reverse))
        rows = self.golden.data["literal_costs"]
        scalars = set(FOLDS.values()) | {0, 32, 33, 127, 128, 2047, 2048, 0xFFFF, 0x10000, 0x10FFFF}
        self.assertEqual({cp for cp, _, _ in rows}, scalars)
        for cp, forward, reverse in rows:
            self.assertGreaterEqual(reverse - 176, forward - 160, hex(cp))
            self.assertEqual(self.module.pc_wake_literal_cost(cp), reverse - 176, hex(cp))
            if self.oracle:
                self.assertEqual(live_cost("(?i)^(?:" + re.escape(chr(cp)) + ")"), (forward, reverse), hex(cp))

    def test_mixed_configuration_admission_against_actual_original(self):
        cases = self.golden.data["admissions"]
        self.assertEqual(len(cases), 204)
        for phrases, admitted in cases:
            state = Guarded(2080 + 3032 * len(phrases))
            source = Guarded(pack_phrases(phrases))
            handle = self.oracle.init(phrases, 50, False, True) if self.oracle else None
            result = self.module.pc_wake_init(*state.args, *source.args, 50, False, True)
            try:
                self.assertEqual(result, 0 if admitted else ARG_ERROR, repr(phrases))
                if self.oracle:
                    self.assertEqual(bool(handle), admitted, repr(phrases))
                state.check(self, unchanged=not admitted)
                source.check(self, unchanged=True)
            finally:
                if handle:
                    self.oracle.module.wake_oracle_drop(handle)

if __name__ == "__main__":
    unittest.main()
