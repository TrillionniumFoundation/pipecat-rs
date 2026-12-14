"""Native full ordered-start qualification against mandatory actual-Rust evidence."""
from __future__ import annotations

import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import subprocess
import sys
import unittest

from native import Buffer, load_module
from generate_start_full_golden import Original, config_bytes, strategy, SOURCE_PATHS


ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
STATE, ARG, CAPACITY, UTF8 = 0x80000001, 0x80000002, 0x80000003, 0x80000004
MAX = (1 << 64) - 1
EVENT_BYTES = 1568


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def word(raw, at):
    return struct.unpack_from("<Q", raw, at)[0]


def packed(*values):
    return struct.pack("<" + "Q" * len(values), *values)


def call(module, name, *arguments):
    args = []
    for argument in arguments:
        args.extend((argument.ptr, argument.size) if isinstance(argument, Buffer) else (argument,))
    result = getattr(module, "pc_full_start_" + name)(*args)
    if result >> 32:
        raise AssertionError("unexpected borrowed ABI status: " + hex(result))
    return result


class Native:
    def __init__(self, module, strategies=None):
        self.module = module
        self.config = None if strategies is None else Buffer(config_bytes(strategies))
        required = 176 if self.config is None else call(module, "required", self.config)
        if required >= 0x80000000:
            raise ValueError("native rejected configuration: " + hex(required))
        self.used = required
        self.state = Buffer(required + 37, fill=0xA5)
        status = call(module, "init_default", self.state) if self.config is None else call(
            module, "init", self.state, self.config)
        if status:
            raise AssertionError("native init failed: " + hex(status))
        self.check()

    def check(self):
        self.state.assert_canaries()
        if self.state.bytes()[self.used:] != bytes([0xA5]) * 37:
            raise AssertionError("native wrote beyond its used arena")
        if self.config:
            self.config.assert_canaries()

    def step(self, operation, text="", now=0):
        events = []
        if operation <= 10:
            output = Buffer(EVENT_BYTES + 23, fill=0xCC)
            if operation == 10:
                result = call(self.module, "advance", self.state, now, output)
            else:
                data = Buffer(text.encode() if isinstance(text, str) else text)
                result = call(self.module, "process", self.state, operation, data, now, output)
                data.assert_canaries()
            if result >= 0x80000000:
                raise AssertionError("valid step rejected: " + hex(result))
            raw = output.bytes()
            count = word(raw, 0)
            if count > 65:
                raise AssertionError("event output count exceeds bound")
            events = [list(struct.unpack_from("<3Q", raw, 8 + index * 24)) for index in range(count)]
            if raw[8 + count * 24:] != bytes([0xCC]) * (len(raw) - 8 - count * 24):
                raise AssertionError("native changed unused event output")
            output.assert_canaries()
        elif operation == 11:
            result = call(self.module, "notify_started", self.state, now)
        elif operation in (12, 13, 14, 15):
            result = call(self.module, {12: "notify_stopped", 13: "reset",
                                       14: "remove_transcription", 15: "cleanup"}[operation], self.state)
        elif operation == 16:
            result = 0
        else:
            raise ValueError("unknown test operation")
        if result >= 0x80000000:
            raise AssertionError("valid lifecycle rejected: " + hex(result))
        self.check()
        return result, events

    def deadline(self):
        before = self.state.bytes()
        output = Buffer(33, fill=0xCE)
        result = call(self.module, "deadline", self.state, output)
        if result:
            raise AssertionError("deadline query rejected: " + hex(result))
        if before != self.state.bytes() or output.bytes()[16:] != bytes([0xCE]) * 17:
            raise AssertionError("deadline query mutated unrelated bytes")
        output.assert_canaries()
        return list(struct.unpack_from("<2Q", output.bytes()))

    def snapshot(self):
        raw = self.state.bytes()
        count = word(raw, 8)
        header = [word(raw, 16), count, call(self.module, "resolves_proposals", self.state), *self.deadline()]
        rows = []
        for index in range(count):
            row = 48 + 64 * index
            kind = word(raw, row)
            if kind != 5:
                rows.append([kind, word(raw, row + 48) if kind == 4 else 0, 0, 0, ""])
                continue
            origin = word(raw, row + 24)
            active, deadline = word(raw, origin + 32), word(raw, origin + 40)
            length, head = word(raw, origin + 48), word(raw, origin + 64)
            accumulated = "".join(chr(word(raw, origin + 80 + ((head + i) % 250) * 8))
                                  for i in range(length))
            rows.append([kind, 0, active, deadline if active else 0, accumulated])
        self.check()
        return [header, rows]


class FullStartNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("turns/start_full")
        path = HERE / "data/start_full_original_golden.json"
        receipt = json.loads(path.with_suffix(".receipt.json").read_text())
        if receipt["schema"] != "pipecat.hia.start_full_golden_receipt.v1":
            raise AssertionError("mandatory original evidence receipt schema changed")
        if digest(path) != receipt["golden_sha256"]:
            raise AssertionError("mandatory original evidence bytes changed")
        for relative, expected in receipt["sources"].items():
            if digest(ROOT / relative) != expected:
                raise AssertionError("mandatory original evidence is stale: " + relative)
        original_receipt = receipt["oracle_receipt"]
        if original_receipt["schema"] != "pipecat.hia.start_full_oracle.v1":
            raise AssertionError("golden observations lack actual-Rust oracle provenance")
        for key, relative in SOURCE_PATHS.items():
            if original_receipt[key] != receipt["sources"][relative]:
                raise AssertionError("golden and actual-Rust source identities differ")
        cls.golden = json.loads(path.read_text())
        if cls.golden["schema"] != "pipecat.hia.start_full_original_observations.v1":
            raise AssertionError("mandatory original observation schema changed")
        cls.receipt = receipt
        live = os.environ.get("PIPECAT_START_FULL_ORACLE")
        cls.original = Original(live) if live else None

    def test_direct_native_build_and_reproducible_arena_source(self):
        subprocess.run([sys.executable, "-I", "-B", str(ROOT / "hia/turns/generate_start_full.py"), "--check"],
                       check=True, capture_output=True, text=True)
        receipt = self.module.hia_receipt
        claims = receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for name in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertFalse(claims[name])
        public = {name for name, value in receipt["signatures"].items() if value["borrowed"]}
        expected = {"pc_full_start_" + name for name in (
            "required", "init", "init_default", "advance", "process", "notify_started", "notify_stopped",
            "reset", "cleanup", "remove_transcription", "resolves_proposals", "deadline", "phrase")}
        self.assertEqual(public, expected)
        self.assertEqual(self.receipt["sequence_count"], 55)
        self.assertEqual(self.receipt["step_count"], 6013)
        self.assertEqual(self.receipt["admission_count"], 107)
        self.assertEqual(self.receipt["serialized_count"], 114)

    def test_original_ordered_sequences_and_all_observable_state(self):
        for case in self.golden["sequences"]:
            native = Native(self.module, case["strategies"])
            self.assertEqual(native.snapshot(), case["initial"], case["name"])
            handle = self.original.init(case["strategies"]) if self.original else None
            try:
                if self.original:
                    self.assertTrue(handle, case["name"])
                    self.assertEqual(self.original.snapshot(handle), case["initial"], case["name"])
                for index, (operation, text, now, decision, events, snapshot) in enumerate(case["steps"]):
                    context = case["name"] + " step " + str(index)
                    self.assertEqual(native.step(operation, text, now), (decision, events), context)
                    self.assertEqual(native.snapshot(), snapshot, context)
                    if self.original:
                        self.assertEqual(self.original.step(handle, operation, text, now), (decision, events), context)
                        self.assertEqual(self.original.snapshot(handle), snapshot, context)
            finally:
                if self.original and handle:
                    self.original.module.start_full_oracle_drop(handle)

    def test_original_constructor_admission_and_global_phrase_bounds(self):
        for name, config, admitted in self.golden["admissions"]:
            raw = Buffer(config_bytes(config))
            required = call(self.module, "required", raw)
            self.assertEqual(required < 0x80000000, admitted, name)
            if admitted:
                native = Native(self.module, config)
                self.assertEqual(native.snapshot()[0][1], len(config), name)
                self.assertEqual(required, 48 + 64 * len(config) + sum(
                    2080 + 3032 * len(row[4]) for row in config if row[0] == 5), name)
            if self.original:
                handle = self.original.init(config)
                self.assertEqual(bool(handle), admitted, name)
                if handle:
                    self.original.module.start_full_oracle_drop(handle)
            raw.assert_canaries()

    def test_original_serialized_config_rejections_are_atomic(self):
        target = Buffer(331312, fill=0xA5)
        before = target.bytes()
        for raw_hex, admitted in self.golden["serialized"]:
            self.assertFalse(admitted)
            raw = Buffer(bytes.fromhex(raw_hex))
            status = call(self.module, "required", raw)
            self.assertIn(status, (ARG, UTF8))
            self.assertEqual(call(self.module, "init", target, raw), status)
            self.assertEqual(target.bytes(), before)
            if self.original:
                handle = self.original.init_raw(raw.bytes())
                self.assertFalse(handle)
            target.assert_canaries()
            raw.assert_canaries()

    def test_default_and_empty_lists_keep_original_contract(self):
        for kind in range(10):
            native = Native(self.module)
            expected = 0x107 if kind == 1 else 0x207 if kind in (2, 3) else 0
            self.assertEqual(native.step(kind, "", 7), (expected, []))
            empty = Native(self.module, [])
            self.assertEqual(empty.step(kind, "wake", 7), (0, []))
            self.assertEqual(empty.snapshot(), [[7, 0, 0, 0, 0], []])
        native = Native(self.module)
        self.assertEqual(native.step(14), (0, []))
        self.assertEqual(native.step(2, "text"), (0, []))
        self.assertEqual(native.step(1), (0x107, []))

    def test_64_timeouts_precede_detection_with_exact_event_capacity(self):
        native = Native(self.module, [strategy(5, 5, timeout=50, phrases=["wake"])] * 64)
        self.assertEqual(native.used, 331312)
        for index in range(64):
            self.assertEqual(native.step(2, "wake", 0), (((index + 1) << 8) | 7, [[2, index, 0]]))
        result, events = native.step(2, "wake", 50)
        self.assertEqual(result, 0x107)
        self.assertEqual(events, [[1, i, 0] for i in range(64)] + [[2, 0, 0]])
        self.assertEqual(native.deadline(), [1, 100])

    def test_early_policy_blocks_keepalive_and_later_bot_observation(self):
        wake = strategy(5, timeout=50, phrases=["wake"])
        native = Native(self.module, [strategy(1), wake, strategy(4, 3, 3)])
        self.assertEqual(native.step(6, "", 0), (0, []))
        self.assertEqual(native.snapshot()[1][2][1], 0)
        self.assertEqual(native.step(2, "wake", 1), (0x207, [[2, 1, 0]]))
        self.assertEqual(native.step(1, "", 40), (0x107, []))
        self.assertEqual(native.deadline(), [1, 51])
        self.assertEqual(native.step(6, "", 41), (0, []))
        self.assertEqual(native.snapshot()[1][2][1], 1)
        self.assertEqual(native.step(2, "one", 42), (8, []))
        self.assertEqual(native.deadline(), [1, 92])

    def test_reset_aggregation_persists_to_later_trigger_and_external_adopts(self):
        native = Native(self.module, [strategy(4, 3, 3), strategy(2, 3)])
        self.assertEqual(native.step(6), (0, []))
        self.assertEqual(native.step(2, "one"), (0x20F, []))
        for flags in (0, 1, 7):
            external = Native(self.module, [strategy(3, flags)])
            self.assertEqual(external.step(4), (0x101, []))
            self.assertEqual(external.step(5), (0x107 if flags & 1 else 0x103, []))

    def test_notification_refreshes_without_expiry_and_stop_is_noop(self):
        native = Native(self.module, [strategy(5, timeout=10, phrases=["wake"]),
                                      strategy(5, 5, timeout=10, phrases=["wake"])])
        native.step(2, "wake", 0)
        native.step(2, "wake", 1)
        native.step(11, now=50)
        rows = native.snapshot()[1]
        self.assertEqual([row[3] for row in rows], [60, 11])
        before = native.state.bytes()
        native.step(12, now=1000)
        self.assertEqual(native.state.bytes(), before)
        self.assertEqual(native.step(10, now=51), (0, [[1, 1, 0]]))
        native.step(15)
        self.assertEqual(native.snapshot()[0], [0, 2, 0, 0, 0])

    def test_removal_is_stable_and_keeps_gate_payloads(self):
        native = Native(self.module, [strategy(2), strategy(5, timeout=10, phrases=["wake"]),
                                      strategy(2), strategy(3), strategy(2)])
        before_used = native.used
        native.step(14)
        self.assertEqual([row[0] for row in native.snapshot()[1]], [5, 3])
        self.assertEqual(native.used, before_used)
        self.assertEqual(native.step(2, "wake", 0), (0x107, [[2, 0, 0]]))
        self.assertEqual(native.step(10, now=10), (0, [[1, 0, 0]]))
        native.step(14)
        native.step(13)
        self.assertEqual(native.snapshot()[0][1:3], [2, 1])

    def test_phrase_and_deadline_queries_preserve_unwritten_bytes(self):
        native = Native(self.module, [strategy(1), strategy(5, timeout=50, phrases=[" İ ", "world", "world"])])
        for index, phrase in enumerate([" İ ", "world", "world"]):
            raw = phrase.encode()
            output = Buffer(len(raw) + 19, fill=0xDD)
            before = native.state.bytes()
            self.assertEqual(call(self.module, "phrase", native.state, 1, index, output), len(raw))
            self.assertEqual(output.bytes(), raw + bytes([0xDD]) * 19)
            self.assertEqual(native.state.bytes(), before)
            short = Buffer(len(raw) - 1, fill=0xCC)
            self.assertEqual(call(self.module, "phrase", native.state, 1, index, short), CAPACITY)
            self.assertEqual(short.bytes(), bytes([0xCC]) * short.size)
        output = Buffer(1000, fill=0xA5)
        for strategy_index, phrase_index in [(0, 0), (2, 0), (MAX & 0xFFFFFFFF, 0), (1, 3)]:
            self.assertEqual(call(self.module, "phrase", native.state, strategy_index, phrase_index, output), ARG)
            self.assertEqual(output.bytes(), bytes([0xA5]) * 1000)
        short = Buffer(15, fill=0xA5)
        self.assertEqual(call(self.module, "deadline", native.state, short), CAPACITY)
        self.assertEqual(short.bytes(), bytes([0xA5]) * 15)
        self.assertEqual(native.deadline(), [0, 0])

    def test_constructor_capacity_and_late_invalid_phrase_are_atomic(self):
        for config in [[], [strategy(1)], [strategy(5, timeout=1, phrases=["wake"])]]:
            raw = Buffer(config_bytes(config))
            size = call(self.module, "required", raw)
            target = Buffer(size - 1, fill=0xCC)
            self.assertEqual(call(self.module, "init", target, raw), CAPACITY)
            self.assertEqual(target.bytes(), bytes([0xCC]) * target.size)
            target.assert_canaries()
        target = Buffer(175, fill=0xCC)
        self.assertEqual(call(self.module, "init_default", target), CAPACITY)
        self.assertEqual(target.bytes(), bytes([0xCC]) * 175)
        raw = Buffer(config_bytes([strategy(5, timeout=1, phrases=["valid", " "])]))
        target = Buffer(10000, fill=0xA5)
        self.assertEqual(call(self.module, "init", target, raw), ARG)
        self.assertEqual(target.bytes(), bytes([0xA5]) * 10000)

    def test_invalid_event_text_and_event_capacity_do_not_advance_time(self):
        native = Native(self.module, [strategy(5, timeout=10, phrases=["wake"])])
        native.step(2, "wake", 1)
        before = native.state.bytes()
        for kind, raw, expected in [(10, b"", ARG), (0xFFFFFFFF, b"", ARG),
                                     (2, b"\xff", UTF8), (3, b"\xed\xa0\x80", UTF8)]:
            text = Buffer(raw)
            events = Buffer(EVENT_BYTES, fill=0xCC)
            self.assertEqual(call(self.module, "process", native.state, kind, text, 1000, events), expected)
            self.assertEqual(native.state.bytes(), before)
            self.assertEqual(events.bytes(), bytes([0xCC]) * EVENT_BYTES)
        events = Buffer(EVENT_BYTES - 1, fill=0xCC)
        self.assertEqual(call(self.module, "advance", native.state, 1000, events), CAPACITY)
        self.assertEqual(call(self.module, "process", native.state, 2, Buffer(b"wake"), 1000, events), CAPACITY)
        self.assertEqual(native.state.bytes(), before)
        self.assertEqual(events.bytes(), bytes([0xCC]) * events.size)

    def test_corrupt_arena_and_inner_metadata_reject_before_mutation(self):
        native = Native(self.module, [strategy(5, timeout=10, phrases=["wake"]),
                                      strategy(4, 3, 3), strategy(5, 5, timeout=7, phrases=["go"])])
        native.step(2, "noise", 1)
        valid = native.state.bytes()
        origin = word(valid, 48 + 24)
        mutations = [(0, 0), (8, 65), (16, 2), (24, 49), (24, 48), (32, len(valid) + 1), (40, 1),
                     (48, 0), (56, 8), (72, origin + 8), (80, 5111), (88, 1), (96, 2), (104, 1),
                     (origin, 0), (origin + 8, 0), (origin + 16, 4), (origin + 24, 2),
                     (origin + 32, 2), (origin + 48, 251), (origin + 56, 65), (origin + 64, 250),
                     (origin + 72, 1), (origin + 80, 0xD800),
                     (origin + 2080, 0), (origin + 2088, 0), (origin + 2096, 251),
                     (origin + 2104, 1), (origin + 3112, 0x110001),
                     (origin + 3112, 0xD800), (origin + 3112, 0x110000)]
        for offset, value in mutations:
            raw = bytearray(valid)
            struct.pack_into("<Q", raw, offset, value)
            state = Buffer(raw)
            events, output, text = Buffer(EVENT_BYTES, fill=0xCC), Buffer(16, fill=0xDD), Buffer(b"wake")
            self.assertEqual(call(self.module, "process", state, 2, text, 1000, events), STATE, (offset, value))
            self.assertEqual(call(self.module, "advance", state, 1000, events), STATE, (offset, value))
            self.assertEqual(call(self.module, "notify_started", state, 1000), STATE, (offset, value))
            for name in ("notify_stopped", "reset", "cleanup", "remove_transcription", "resolves_proposals"):
                self.assertEqual(call(self.module, name, state), STATE, (offset, value, name))
            self.assertEqual(call(self.module, "deadline", state, output), STATE)
            self.assertEqual(call(self.module, "phrase", state, 0, 0, output), STATE)
            self.assertEqual(state.bytes(), bytes(raw))
            self.assertEqual(events.bytes(), bytes([0xCC]) * EVENT_BYTES)
            self.assertEqual(output.bytes(), bytes([0xDD]) * 16)
            state.assert_canaries()
        for size in list(range(48)) + [native.used - 1]:
            state = Buffer(valid[:size])
            before = state.bytes()
            self.assertEqual(call(self.module, "notify_stopped", state), STATE)
            self.assertEqual(state.bytes(), before)
            state.assert_canaries()

    def test_utf8_preflight_and_unicode_word_separators(self):
        native = Native(self.module, [strategy(4, 3, 2)])
        native.step(6)
        for space in ["\t", "\n", "\v", "\f", "\r", "\x1c", "\x1d", "\x1e", "\x1f", " ",
                      "\x85", "\xa0", "\u1680", *map(chr, range(0x2000, 0x200B)),
                      "\u2028", "\u2029", "\u202f", "\u205f", "\u3000"]:
            self.assertEqual(native.step(2, "one" + space + "two")[0], 0x107)
        for other in ["\u200b", "\ufeff", "\0", "\u0345", "🙂"]:
            self.assertEqual(native.step(2, "one" + other + "two")[0], 8)
        malformed = [b"\x80", b"\xc0\x80", b"\xc2", b"\xe0\x80\x80", b"\xed\xa0\x80",
                     b"\xf0\x80\x80\x80", b"\xf4\x90\x80\x80", b"\xf5\x80\x80\x80"]
        before = native.state.bytes()
        for text in malformed:
            events = Buffer(EVENT_BYTES, fill=0xCC)
            self.assertEqual(call(self.module, "process", native.state, 2, Buffer(text), 1000, events), UTF8)
            self.assertEqual(native.state.bytes(), before)
            self.assertEqual(events.bytes(), bytes([0xCC]) * EVENT_BYTES)

    def test_maximum_text_extent_and_bounded_clock_saturation(self):
        native = Native(self.module, [strategy(5, timeout=100, phrases=["wake"])])
        self.assertEqual(native.step(0, b"\xff" * 1048576, 0), (0, []))
        before = native.state.bytes()
        bad = Buffer(b"a" * 1048575 + b"\xff")
        events = Buffer(EVENT_BYTES, fill=0xCC)
        self.assertEqual(call(self.module, "process", native.state, 2, bad, 1000, events), UTF8)
        self.assertEqual(native.state.bytes(), before)
        native.step(2, "wake", MAX - 50)
        self.assertEqual(native.deadline(), [1, MAX])
        self.assertEqual(native.step(10, now=MAX), (0, [[1, 0, 0]]))
        native.step(13)
        self.assertEqual(native.snapshot()[0][0], 0)

    def test_borrowed_abi_range_and_alias_rejections_are_atomic(self):
        native = Native(self.module, [strategy(5, timeout=10, phrases=["wake"])])
        state, output, text = native.state, Buffer(EVENT_BYTES, fill=0xCC), Buffer(b"wake")
        before, old_output = state.bytes(), output.bytes()
        process = self.module.pc_full_start_process
        base = [state.ptr, state.size, 2, text.ptr, text.size, 0, output.ptr, output.size]
        probes = []
        args = base.copy(); args[1] = 1048577; probes.append((args, 1))
        args = base.copy(); args[0] = None; probes.append((args, 2))
        args = base.copy(); args[0] = C.c_void_p(MAX - 3); args[1] = 8; probes.append((args, 3))
        args = base.copy(); args[3] = state.ptr; args[4] = 1; probes.append((args, 4))
        args = base.copy(); args[6] = state.ptr; args[7] = 1; probes.append((args, 4))
        for arguments, status in probes:
            self.assertEqual(process(*arguments), status << 32)
            self.assertEqual(state.bytes(), before)
            self.assertEqual(output.bytes(), old_output)
        self.assertEqual(process(state.ptr, state.size, 0, state.ptr, 0, 0, output.ptr, output.size), 0)
        state.assert_canaries()
        output.assert_canaries()

    def test_independent_instances_do_not_share_gate_or_clock_state(self):
        config = [strategy(5, timeout=10, phrases=["wake"]), strategy(4, 3, 3)]
        first, second = Native(self.module, config), Native(self.module, config)
        untouched = second.state.bytes()
        first.step(2, "wake", 100)
        first.step(6, now=101)
        self.assertEqual(second.state.bytes(), untouched)
        self.assertEqual(second.step(1, now=1), (0, []))
        self.assertEqual(first.deadline(), [1, 110])
        self.assertEqual(second.deadline(), [0, 0])
        second.step(2, "wake", 2)
        self.assertEqual(first.step(10, now=110), (0, [[1, 0, 0]]))
        self.assertEqual(second.deadline(), [1, 12])


if __name__ == "__main__":
    unittest.main()
