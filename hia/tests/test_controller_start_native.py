"""Native Some(start strategies)/None(stop strategies) controller qualification."""
from __future__ import annotations

import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import struct
import subprocess
import sys
import unittest

from native import Buffer, load_module
from test_start_full_native import Native as StartNative
from generate_start_full_golden import strategy, config_bytes
from generate_controller_start_golden import Original, step

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
STATE, ARG, CAPACITY, UTF8, ACTIVE = 0x80000001, 0x80000002, 0x80000003, 0x80000004, 0x80000005
MAX = (1 << 64) - 1
EVENT_BYTES, WORK_BYTES = 3176, 1568


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def word(raw, at):
    return struct.unpack_from("<Q", raw, at)[0]


def call(module, name, *arguments):
    args = []
    for value in arguments:
        args.extend((value.ptr, value.size) if isinstance(value, Buffer) else (value,))
    result = getattr(module, "pc_cs_" + name)(*args)
    if result >> 32:
        raise AssertionError("unexpected controller ABI status: " + hex(result))
    return result


class Native:
    def __init__(self, module, full, config=None, strategies=None):
        self.module, self.full = module, full
        self.starts = StartNative(full, strategies)
        self.state = Buffer(149, fill=0xA5)
        if config is None:
            result = call(module, "init_default", self.state, self.starts.state)
        else:
            settings = Buffer(struct.pack("<5Q", *config))
            result = call(module, "init", self.state, self.starts.state, settings)
            settings.assert_canaries()
        if result:
            raise AssertionError("controller init failed: " + hex(result))
        self.check()

    def check(self):
        self.state.assert_canaries()
        if self.state.bytes()[112:] != bytes([0xA5]) * 37:
            raise AssertionError("controller wrote beyond its fixed state")
        self.starts.check()

    def step(self, inputs, delay=0):
        operation, kind, text, now, argument, emit, reason = inputs
        events = []
        if operation in (0, 1, 2, 3):
            output, work = Buffer(EVENT_BYTES + 23, fill=0xCC), Buffer(WORK_BYTES + 17, fill=0xDD)
            if operation == 0:
                raw = Buffer(text.encode() if isinstance(text, str) else text)
                result = call(self.module, "process", self.state, self.starts.state, kind & 255,
                              raw, now, argument, delay, output, work)
                raw.assert_canaries()
            elif operation in (1, 2):
                result = call(self.module, "advance" if operation == 1 else "mark_model_complete",
                              self.state, self.starts.state, now, output, work)
            else:
                result = call(self.module, "finish", self.state, self.starts.state, emit, reason, output)
            if result:
                raise AssertionError("valid controller operation failed: " + hex(result))
            raw = output.bytes()
            count = word(raw, 0)
            if count > 132:
                raise AssertionError("controller event count exceeds fixed bound")
            events = [list(struct.unpack_from("<3Q", raw, 8 + 24 * index)) for index in range(count)]
            if raw[8 + 24 * count:] != bytes([0xCC]) * (len(raw) - 8 - 24 * count):
                raise AssertionError("unused controller event bytes changed")
            if work.bytes()[WORK_BYTES:] != bytes([0xDD]) * 17:
                raise AssertionError("controller work buffer overflow")
            output.assert_canaries()
            work.assert_canaries()
        elif operation in (4, 5, 6, 7):
            result = call(self.module, {4: "reset", 5: "cleanup", 6: "apply_realtime_mode",
                                       7: "configure_model_gate"}[operation], self.state, self.starts.state)
        elif operation == 8:
            result = 0
        else:
            raise ValueError("unknown test operation")
        self.check()
        return [result, events]

    def deadline(self):
        state, starts = self.state.bytes(), self.starts.state.bytes()
        output, work = Buffer(33, fill=0xCC), Buffer(33, fill=0xDD)
        result = call(self.module, "deadline", self.state, self.starts.state, output, work)
        if result:
            raise AssertionError("controller deadline failed: " + hex(result))
        if state != self.state.bytes() or starts != self.starts.state.bytes():
            raise AssertionError("controller deadline query changed a state")
        if output.bytes()[16:] != bytes([0xCC]) * 17 or work.bytes()[16:] != bytes([0xDD]) * 17:
            raise AssertionError("deadline query changed unused output")
        output.assert_canaries()
        work.assert_canaries()
        return list(struct.unpack_from("<2Q", output.bytes()))

    def snapshot(self):
        raw = self.state.bytes()
        flags = call(self.module, "state_flags", self.state, self.starts.state)
        resolvers = call(self.module, "resolves_proposals", self.state, self.starts.state)
        timers = [word(raw, at) if flags & present else 0 for at, present in (
            (64, 128), (72, 256), (80, 512), (88, 1024), (96, 2048))]
        header = [word(raw, at) for at in (8, 16, 24, 32, 40, 48)]
        header += [flags, *timers, resolvers & 1, (resolvers >> 1) & 1, *self.deadline()]
        self.check()
        return [header, self.starts.snapshot()]


class ControllerStartNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.full = load_module("turns/start_full")
        cls.module = load_module("turns/controller_start")
        path = HERE / "data/controller_start_original_golden.json"
        cls.receipt = json.loads(path.with_suffix(".receipt.json").read_text())
        if cls.receipt["schema"] != "pipecat.hia.controller_start_golden_receipt.v1":
            raise AssertionError("controller golden receipt schema mismatch")
        if digest(path) != cls.receipt["golden_sha256"]:
            raise AssertionError("mandatory controller observations changed")
        for relative, expected in cls.receipt["sources"].items():
            if digest(ROOT / relative) != expected:
                raise AssertionError("controller observations stale: " + relative)
        oracle = cls.receipt["oracle_receipt"]
        if oracle["schema"] != "pipecat.hia.controller_start_oracle.v1":
            raise AssertionError("controller observations lack actual-Rust provenance")
        for relative, expected in oracle["original_sources"].items():
            if cls.receipt["sources"][relative] != expected:
                raise AssertionError("controller source identities disagree")
        cls.golden = json.loads(path.read_text())
        if cls.golden["schema"] != "pipecat.hia.controller_start_original_observations.v1":
            raise AssertionError("controller observation schema mismatch")
        live = os.environ.get("PIPECAT_CONTROLLER_START_ORACLE")
        cls.original = Original(live) if live else None

    def test_original_controller_sequences_and_all_observable_state(self):
        for case in self.golden["sequences"]:
            native = Native(self.module, self.full, case["config"], case["strategies"])
            self.assertEqual(native.snapshot(), case["initial"], case["name"])
            handle = self.original.init(case["config"], case["strategies"]) if self.original else None
            try:
                if self.original:
                    self.assertTrue(handle, case["name"])
                    self.assertEqual(self.original.snapshot(handle), case["initial"], case["name"])
                for index, (inputs, expected, snapshot) in enumerate(case["steps"]):
                    context = case["name"] + " step " + str(index) + " " + str(inputs[:2])
                    self.assertEqual(native.step(inputs), expected, context)
                    self.assertEqual(native.snapshot(), snapshot, context)
                    if self.original:
                        self.assertEqual(list(self.original.step(handle, inputs)), expected, context)
                        self.assertEqual(self.original.snapshot(handle), snapshot, context)
            finally:
                if self.original and handle:
                    self.original.module.cs_oracle_drop(handle)

    def test_native_build_and_closed_source_composition(self):
        subprocess.run([sys.executable, "-I", "-B", str(ROOT / "hia/turns/generate_controller_start.py"), "--check"],
                       check=True, capture_output=True, text=True)
        claims = self.module.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for name in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertFalse(claims[name])
        self.assertEqual(self.receipt["sequence_count"], 82)
        self.assertEqual(self.receipt["step_count"], 5559)
        public = {name for name, value in self.module.hia_receipt["signatures"].items() if value["borrowed"]}
        expected = {"pc_cs_" + name for name in ("init", "init_default", "process", "advance",
            "mark_model_complete", "finish", "cleanup", "reset", "apply_realtime_mode",
            "configure_model_gate", "state_flags", "resolves_proposals", "deadline", "phrase")}
        self.assertEqual(public, expected)


    def make(self, config=None, strategies=None):
        return Native(self.module, self.full, config, strategies)

    def test_wake_reset_started_and_stopped_event_order(self):
        native = self.make([0, 0, 0, 100, 8], [
            strategy(4, 3, 3), strategy(5, timeout=50, phrases=["wake"])])
        self.assertEqual(native.step(step(kind=12)), [0, []])
        self.assertEqual(native.step(step(kind=7, text="wake", now=1)),
                         [0, [[2, 1, 0], [1, 0, 0], [4, 1, 1], [5, 1, 1]]])
        self.assertEqual(native.snapshot()[0][6], 0)
        self.assertEqual(native.starts.snapshot()[1][0][1], 0)
        self.assertEqual(native.deadline(), [1, 51])

    def test_some_empty_observes_speech_and_resolvers_are_independent(self):
        empty = self.make([10, 0, 0, 100, 11], [])
        self.assertEqual(empty.step(step(kind=5, now=1)), [0, []])
        self.assertEqual(empty.snapshot()[0][6], 8)
        self.assertEqual(empty.snapshot()[0][12:14], [0, 0])
        self.assertEqual(empty.step(step(kind=7, text="words", now=2)), [0, []])
        self.assertEqual(empty.deadline(), [0, 0])
        external = self.make([10, 0, 0, 100, 8], [strategy(3)])
        self.assertEqual(external.snapshot()[0][12:14], [1, 0])
        self.assertEqual(external.step(step(kind=5, now=1)), [0, [[4, 1, 1]]])
        self.assertEqual(external.step(step(kind=6, now=2)), [0, []])
        self.assertTrue(external.snapshot()[0][6] & 8)
        self.assertEqual(external.step(step(kind=4, now=3)), [0, [[5, 0, 3]]])

    def test_active_start_proposals_do_not_repeat_start_notifications(self):
        native = self.make([100, 0, 0, 500, 11], [strategy(4, 3, 3), strategy(2, 3)])
        native.step(step(kind=12))
        self.assertEqual(native.step(step(kind=7, text="one", now=1)), [0, [[1, 0, 0], [4, 1, 1]]])
        self.assertEqual(native.starts.snapshot()[1][0][1], 0)
        native.step(step(kind=12, now=2))
        self.assertEqual(native.step(step(kind=7, text="one", now=3)), [0, [[1, 0, 0]]])
        self.assertEqual(native.starts.snapshot()[1][0][1], 1)
        disabled = self.make([100, 0, 0, 500, 3], [strategy(5, timeout=50, phrases=["wake"])])
        self.assertEqual(disabled.step(step(kind=7, text="wake")), [0, [[2, 0, 0], [4, 1, 0]]])

    def test_cleanup_clock_split_and_realtime_removal_survive_reset(self):
        native = self.make([10, 0, 0, 100, 11], [
            strategy(5, timeout=50, phrases=["wake"]), strategy(2, 3), strategy(1)])
        native.step(step(kind=7, text="wake", now=100))
        self.assertEqual(native.step(step(operation=5, now=1000)), [0, []])
        self.assertEqual(native.snapshot()[0][5], 100)
        self.assertEqual(native.starts.snapshot()[0][0], 0)
        self.assertEqual(native.step(step(kind=7, text="wake", now=1)), [0, [[2, 0, 0], [4, 1, 1]]])
        self.assertEqual(native.starts.snapshot()[0][0], 100)
        native.step(step(operation=6))
        self.assertEqual([row[0] for row in native.starts.snapshot()[1]], [5, 1])
        self.assertEqual(native.snapshot()[0][4], 8)
        native.step(step(operation=4))
        self.assertEqual(native.snapshot()[0][5:7], [0, 0])
        self.assertEqual(native.starts.snapshot()[0][0], 0)
        self.assertEqual([row[0] for row in native.starts.snapshot()[1]], [5, 1])
        self.assertEqual(native.snapshot()[0][4], 8)

    def test_gate_deadline_is_visible_while_audible_and_keepalive_does_not_touch_watchdog(self):
        native = self.make([10, 0, 0, 5, 11], [strategy(5, timeout=50, phrases=["wake"]), strategy(1)])
        native.step(step(kind=7, text="wake"))
        native.step(step(kind=1, now=1))
        self.assertEqual(native.deadline(), [1, 51])
        self.assertEqual(native.step(step(operation=1, now=51)), [0, [[3, 0, 0]]])
        self.assertEqual(native.deadline(), [0, 0])
        self.assertTrue(native.snapshot()[0][6] & 1)
        self.assertTrue(native.snapshot()[0][6] & 8)
        silent = self.make([1000, 0, 0, 10, 11], [strategy(5, timeout=50, phrases=["wake"])])
        silent.step(step(kind=7, text="wake"))
        silent.step(step(kind=14, now=9))
        self.assertEqual(silent.deadline(), [1, 10])
        self.assertEqual(silent.step(step(kind=14, now=10)), [0, [[5, 1, 5]]])
        self.assertEqual(silent.deadline(), [1, 60])

    def test_model_completion_preserves_stt_budget_and_original_verdict_time(self):
        native = self.make([10, 30, 3, 100, 27], [strategy(1), strategy(2, 3)])
        native.step(step(kind=1))
        native.step(step(kind=7, text="words", now=1))
        native.step(step(kind=2, now=5))
        self.assertEqual(native.step(step(operation=2, now=7)), [0, []])
        state = native.snapshot()[0]
        self.assertEqual(state[8:11], [7, 32, 32])
        self.assertEqual(native.step(step(operation=1, now=31)), [0, []])
        self.assertEqual(native.step(step(operation=1, now=32)), [0, [[5, 1, 2]]])

    def test_physical_delivery_delay_is_clamped_and_interim_restores_safety(self):
        native = self.make([10, 100, 30, 500, 11], [strategy(1), strategy(2, 3)])
        native.step(step(kind=1))
        native.step(step(kind=8, text="words", now=1))
        native.step(step(kind=2, now=2), delay=40)
        self.assertEqual(native.snapshot()[0][8:11], [12, 2, 32])
        native.step(step(kind=9, text="revision", now=3))
        self.assertEqual(native.snapshot()[0][9:11], [32, 32])
        self.assertEqual(native.step(step(operation=1, now=31)), [0, []])
        self.assertEqual(native.step(step(operation=1, now=32)), [0, [[5, 1, 1]]])
        saturated = self.make([10, 100, 30, 500, 11], [strategy(1), strategy(2, 3)])
        saturated.step(step(kind=1))
        saturated.step(step(kind=7, text="words", now=1))
        saturated.step(step(kind=2, now=2), delay=MAX)
        self.assertEqual(saturated.snapshot()[0][8:11], [12, 2, 2])

    def test_binding_resets_preexisting_start_runtime_and_initialization_errors_are_atomic(self):
        starts = StartNative(self.full, [strategy(5, timeout=50, phrases=["wake"]), strategy(4, 3, 3)])
        starts.step(2, "wake", 100)
        starts.step(6, "", 101)
        old_starts = starts.state.bytes()
        state = Buffer(149, fill=0xA5)
        for raw in [bytes(39), struct.pack("<5Q", 10, 20, 3, 100, 32)]:
            config = Buffer(raw)
            self.assertEqual(call(self.module, "init", state, starts.state, config), ARG)
            self.assertEqual(state.bytes(), bytes([0xA5]) * 149)
            self.assertEqual(starts.state.bytes(), old_starts)
        short = Buffer(111, fill=0xCC)
        self.assertEqual(call(self.module, "init_default", short, starts.state), CAPACITY)
        self.assertEqual(short.bytes(), bytes([0xCC]) * 111)
        self.assertEqual(starts.state.bytes(), old_starts)
        self.assertEqual(call(self.module, "init_default", state, starts.state), 0)
        self.assertEqual(starts.snapshot()[0][0], 0)
        self.assertEqual(starts.snapshot()[1], [[5, 0, 0, 0, ""], [4, 0, 0, 0, ""]])
        self.assertEqual(state.bytes()[112:], bytes([0xA5]) * 37)
        state.assert_canaries()
        starts.check()

    def test_invalid_event_utf8_and_capacities_leave_all_buffers_unchanged(self):
        native = self.make([10, 0, 0, 100, 11], [strategy(5, timeout=10, phrases=["wake"])])
        native.step(step(kind=7, text="wake", now=1))
        state, starts = native.state.bytes(), native.starts.state.bytes()
        for kind, raw, expected in [(16, b"", ARG), (0xFFFFFFFF, b"", ARG),
                                     (7, b"\xff", UTF8), (8, b"\xed\xa0\x80", UTF8), (9, b"\xc0\x80", UTF8)]:
            output, work = Buffer(EVENT_BYTES, fill=0xCC), Buffer(WORK_BYTES, fill=0xDD)
            self.assertEqual(call(self.module, "process", native.state, native.starts.state,
                                  kind, Buffer(raw), 1000, 0, 0, output, work), expected)
            self.assertEqual(output.bytes(), bytes([0xCC]) * EVENT_BYTES)
            self.assertEqual(work.bytes(), bytes([0xDD]) * WORK_BYTES)
            self.assertEqual(native.state.bytes(), state)
            self.assertEqual(native.starts.state.bytes(), starts)
        for event_size, work_size in [(EVENT_BYTES - 1, WORK_BYTES), (EVENT_BYTES, WORK_BYTES - 1)]:
            output, work = Buffer(event_size, fill=0xCC), Buffer(work_size, fill=0xDD)
            for name in ("advance", "mark_model_complete"):
                self.assertEqual(call(self.module, name, native.state, native.starts.state, 1000, output, work), CAPACITY)
            self.assertEqual(call(self.module, "process", native.state, native.starts.state,
                                  7, Buffer(b"wake"), 1000, 0, 0, output, work), CAPACITY)
            self.assertEqual(output.bytes(), bytes([0xCC]) * event_size)
            self.assertEqual(work.bytes(), bytes([0xDD]) * work_size)
            self.assertEqual(native.state.bytes(), state)
            self.assertEqual(native.starts.state.bytes(), starts)
        self.assertEqual(native.step(step(kind=0, text=b"\xff", now=1000)),
                         [0, [[3, 0, 0], [5, 1, 1]]])

    def test_joint_state_corruption_and_future_child_clock_reject_atomically(self):
        native = self.make([10, 0, 0, 100, 11], [strategy(5, timeout=10, phrases=["wake"])])
        native.step(step(kind=7, text="wake", now=1))
        controller, child = native.state.bytes(), native.starts.state.bytes()
        origin = word(child, 72)
        cases = []
        for offset, value in [(0, 0), (40, 32), (56, 16384), (104, 1)]:
            mutated = bytearray(controller); struct.pack_into("<Q", mutated, offset, value)
            cases.append((bytes(mutated), child))
        for offset, value in [(0, 0), (8, 65), (24, 49), (72, origin + 8),
                              (origin + 8, 0), (origin + 56, 65)]:
            mutated = bytearray(child); struct.pack_into("<Q", mutated, offset, value)
            cases.append((controller, bytes(mutated)))
        future = bytearray(child)
        struct.pack_into("<Q", future, 16, 2)
        struct.pack_into("<Q", future, origin + 24, 2)
        cases.append((controller, bytes(future)))
        cases += [(controller[:size], child) for size in (0, 1, 111)]
        cases += [(controller, child[:47])]
        for state_bytes, start_bytes in cases:
            state, starts = Buffer(state_bytes), Buffer(start_bytes)
            output, work, text = Buffer(EVENT_BYTES, fill=0xCC), Buffer(WORK_BYTES, fill=0xDD), Buffer(b"wake")
            self.assertEqual(call(self.module, "process", state, starts, 7, text, 1000, 0, 0, output, work), STATE)
            for name in ("advance", "mark_model_complete"):
                self.assertEqual(call(self.module, name, state, starts, 1000, output, work), STATE)
            self.assertEqual(call(self.module, "finish", state, starts, True, 6, output), STATE)
            for name in ("reset", "cleanup", "apply_realtime_mode", "configure_model_gate",
                         "state_flags", "resolves_proposals"):
                self.assertEqual(call(self.module, name, state, starts), STATE)
            self.assertEqual(call(self.module, "deadline", state, starts, output, work), STATE)
            self.assertEqual(call(self.module, "phrase", state, starts, 0, 0, output), STATE)
            self.assertEqual(state.bytes(), state_bytes)
            self.assertEqual(starts.bytes(), start_bytes)
            self.assertEqual(output.bytes(), bytes([0xCC]) * EVENT_BYTES)
            self.assertEqual(work.bytes(), bytes([0xDD]) * WORK_BYTES)
            state.assert_canaries(); starts.assert_canaries()

    def test_model_gate_active_error_and_invalid_finish_preserve_both_states(self):
        native = self.make([10, 0, 0, 100, 11], [strategy(5, timeout=50, phrases=["wake"])])
        native.step(step(kind=7, text="wake"))
        state, starts = native.state.bytes(), native.starts.state.bytes()
        self.assertEqual(call(self.module, "configure_model_gate", native.state, native.starts.state), ACTIVE)
        for reason in (0, 8, 0xFFFFFFFF):
            output = Buffer(EVENT_BYTES, fill=0xCC)
            self.assertEqual(call(self.module, "finish", native.state, native.starts.state, True, reason, output), ARG)
            self.assertEqual(output.bytes(), bytes([0xCC]) * EVENT_BYTES)
        short = Buffer(EVENT_BYTES - 1, fill=0xCC)
        self.assertEqual(call(self.module, "finish", native.state, native.starts.state, True, 6, short), CAPACITY)
        self.assertEqual(short.bytes(), bytes([0xCC]) * short.size)
        self.assertEqual(native.state.bytes(), state)
        self.assertEqual(native.starts.state.bytes(), starts)

    def test_queries_preserve_state_and_unwritten_outputs(self):
        native = self.make([10, 0, 0, 100, 11], [strategy(1), strategy(5, timeout=50, phrases=[" İ ", "wake"])])
        state, starts = native.state.bytes(), native.starts.state.bytes()
        for output_size, work_size in [(15, 16), (16, 15)]:
            output, work = Buffer(output_size, fill=0xCC), Buffer(work_size, fill=0xDD)
            self.assertEqual(call(self.module, "deadline", native.state, native.starts.state, output, work), CAPACITY)
            self.assertEqual(output.bytes(), bytes([0xCC]) * output_size)
            self.assertEqual(work.bytes(), bytes([0xDD]) * work_size)
        output = Buffer(1000, fill=0xCC)
        for policy, phrase in [(0, 0), (2, 0), (1, 2)]:
            self.assertEqual(call(self.module, "phrase", native.state, native.starts.state, policy, phrase, output), ARG)
            self.assertEqual(output.bytes(), bytes([0xCC]) * 1000)
        short = Buffer(3, fill=0xDD)
        self.assertEqual(call(self.module, "phrase", native.state, native.starts.state, 1, 0, short), CAPACITY)
        self.assertEqual(short.bytes(), bytes([0xDD]) * 3)
        raw = " İ ".encode()
        self.assertEqual(call(self.module, "phrase", native.state, native.starts.state, 1, 0, output), len(raw))
        self.assertEqual(output.bytes(), raw + bytes([0xCC]) * (1000 - len(raw)))
        self.assertEqual(native.state.bytes(), state)
        self.assertEqual(native.starts.state.bytes(), starts)
        self.assertEqual(native.deadline(), [0, 0])

    def test_64_gate_expiries_preserve_controller_boundary_order_and_native_saturation(self):
        native = self.make([0, 0, 0, 100, 8], [strategy(5, 5, timeout=50, phrases=["wake"])] * 64)
        for index in range(64):
            self.assertEqual(native.step(step(kind=7, text="wake")),
                             [0, [[2, index, 0], [4, 1, 1], [5, 1, 1]]])
        self.assertEqual(native.step(step(kind=7, text="wake", now=50)),
                         [0, [[3, i, 0] for i in range(64)] + [[2, 0, 0], [4, 1, 1], [5, 1, 1]]])
        bounded = self.make([0, 0, 0, 100, 8], [strategy(5, timeout=1, phrases=["wake"])])
        self.assertEqual(bounded.step(step(kind=7, text="wake", now=MAX)),
                         [0, [[2, 0, 0], [4, 1, 1], [3, 0, 0], [5, 1, 1]]])
        self.assertEqual(bounded.deadline(), [0, 0])

    def test_borrowed_abi_alias_null_extent_and_pointer_overflow_are_atomic(self):
        native = self.make([10, 0, 0, 100, 11], [strategy(5, timeout=50, phrases=["wake"])])
        state, starts = native.state, native.starts.state
        text, output, work = Buffer(b"wake"), Buffer(EVENT_BYTES, fill=0xCC), Buffer(WORK_BYTES, fill=0xDD)
        before = [state.bytes(), starts.bytes(), output.bytes(), work.bytes()]
        base = [state.ptr, state.size, starts.ptr, starts.size, 7, text.ptr, text.size,
                0, 0, 0, output.ptr, output.size, work.ptr, work.size]
        probes = []
        args = base.copy(); args[1] = 1048577; probes.append((args, 1))
        args = base.copy(); args[0] = None; probes.append((args, 2))
        args = base.copy(); args[0] = C.c_void_p(MAX - 3); args[1] = 8; probes.append((args, 3))
        args = base.copy(); args[2] = state.ptr; args[3] = state.size; probes.append((args, 4))
        args = base.copy(); args[5] = starts.ptr; args[6] = 1; probes.append((args, 4))
        args = base.copy(); args[12] = output.ptr; args[13] = output.size; probes.append((args, 4))
        for arguments, expected in probes:
            self.assertEqual(self.module.pc_cs_process(*arguments), expected << 32)
            self.assertEqual([state.bytes(), starts.bytes(), output.bytes(), work.bytes()], before)
        self.assertEqual(self.module.pc_cs_process(state.ptr, state.size, starts.ptr, starts.size,
                         0, state.ptr, 0, 0, 0, 0, output.ptr, output.size, work.ptr, work.size), 0)
        for buffer in (state, starts, output, work):
            buffer.assert_canaries()

    def test_unaligned_controller_start_and_event_buffers(self):
        class OddBuffer(Buffer):
            def __init__(self, data_or_size, fill=0):
                data = bytes([fill]) * data_or_size if isinstance(data_or_size, int) else bytes(data_or_size)
                self.size = len(data)
                self.prefix, self.suffix = bytes(range(33)), bytes(reversed(range(32)))
                self._buffer = C.create_string_buffer(self.prefix + data + self.suffix)
                self.pointer = self.ptr = C.c_void_p(C.addressof(self._buffer) + 33)
        starts = StartNative(self.full, [strategy(5, timeout=50, phrases=["wake"])])
        starts.state = OddBuffer(starts.state.bytes())
        state, events, work, text = OddBuffer(149, fill=0xA5), OddBuffer(EVENT_BYTES, fill=0xCC), OddBuffer(WORK_BYTES), OddBuffer(b"wake")
        self.assertEqual(call(self.module, "init_default", state, starts.state), 0)
        self.assertEqual(call(self.module, "process", state, starts.state, 7, text, 0, 0, 0, events, work), 0)
        self.assertEqual(word(events.bytes(), 0), 2)
        self.assertEqual(struct.unpack_from("<6Q", events.bytes(), 8), (2, 0, 0, 4, 1, 1))
        self.assertEqual(state.bytes()[112:], bytes([0xA5]) * 37)
        for buffer in (state, starts.state, events, work, text):
            buffer.assert_canaries()

if __name__ == "__main__":
    unittest.main()
