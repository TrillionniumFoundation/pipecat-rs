"""Native custom-controller qualification against mandatory actual-Rust evidence."""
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
from generate_start_full_golden import strategy
from generate_controller_start_golden import step
from generate_controller_custom_golden import Original, stop_strategy, stop_config_bytes

ROOT = Path(__file__).resolve().parents[2]
HERE = Path(__file__).resolve().parent
STATE, ARG, CAPACITY, UTF8, ACTIVE, ANALYZER = range(0x80000001, 0x80000007)
MAX = (1 << 64) - 1
EVENT_BYTES, WORK_BYTES, DECISION_BYTES = 4360, 1568, 2112


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def word(raw, at):
    return struct.unpack_from("<Q", raw, at)[0]


def call(module, name, *arguments):
    lowered = []
    for argument in arguments:
        lowered.extend((argument.ptr, argument.size) if isinstance(argument, Buffer) else (argument,))
    result = getattr(module, "pc_cc_" + name)(*lowered)
    if result >> 32:
        raise AssertionError("unexpected custom-controller ABI status: " + hex(result))
    return result


class Stops:
    def __init__(self, module, policies):
        self.module, self.count = module, len(policies)
        self.used = 64 + 160 * self.count
        self.state = Buffer(self.used + 37, fill=0xB6)
        config = Buffer(stop_config_bytes(policies))
        result = module.turn_stop_init(config.ptr, config.size, self.state.ptr, self.state.size)
        if result:
            raise AssertionError("stop configuration failed: " + hex(result))
        config.assert_canaries()
        self.check()

    def check(self):
        self.state.assert_canaries()
        if self.state.bytes()[self.used:] != bytes([0xB6]) * 37:
            raise AssertionError("stop state tail changed")

    def snapshot(self):
        before = self.state.bytes()
        request, text, response = Buffer(struct.pack("<8Q", 7, 0, 0, 0, 0, 0, 0, 0)), Buffer(b""), Buffer(DECISION_BYTES)
        result = self.module.turn_stop_step(request.ptr, request.size, text.ptr, text.size,
                                           self.state.ptr, self.state.size, response.ptr, response.size)
        if result or self.state.bytes() != before:
            raise AssertionError("stop snapshot mutated state or failed: " + hex(result))
        header = [word(before, at) for at in range(8, 64, 8)]
        header += [word(response.bytes(), 32), word(response.bytes(), 40)]
        rows = []
        for index in range(self.count):
            row = list(struct.unpack_from("<20Q", before, 64 + 160 * index))
            for presence, value in [(9, 10), (11, 12), (13, 14)]:
                if not row[presence]:
                    row[value] = 0
            rows.append(row)
        for buffer in (request, text, response):
            buffer.assert_canaries()
        self.check()
        return [header, rows]


class Native:
    def __init__(self, module, full, stops_module, config=None, starts=None, stops=(), seed=1, counter=None):
        self.module = module
        self.starts = StartNative(full, starts)
        self.stops = Stops(stops_module, stops)
        self.state = Buffer(181, fill=0xA5)
        self.counter = counter
        if self.counter is None:
            self.counter = Buffer(39, fill=0xA6)
            result = call(module, "counter_init", self.counter, seed)
            if result:
                raise AssertionError("request-counter init failed: " + hex(result))
        if config is None:
            result = call(module, "init_default", self.state, self.starts.state, self.stops.state)
        else:
            settings = Buffer(struct.pack("<5Q", *config))
            result = call(module, "init", self.state, self.starts.state, self.stops.state, settings)
            settings.assert_canaries()
        if result:
            raise AssertionError("custom-controller init failed: " + hex(result))
        self.check()

    def check(self):
        self.state.assert_canaries()
        self.counter.assert_canaries()
        if self.state.bytes()[144:] != bytes([0xA5]) * 37:
            raise AssertionError("custom-controller state tail changed")
        if self.counter.bytes()[16:] != bytes([0xA6]) * 23:
            raise AssertionError("request counter tail changed")
        self.starts.check()
        self.stops.check()

    def step(self, inputs, delay=0):
        operation, kind, text, now, argument, emit, reason = inputs
        events = []
        if operation in (0, 1, 2, 3, 9):
            output = Buffer(EVENT_BYTES + 23, fill=0xCC)
            work = Buffer(WORK_BYTES + 17, fill=0xDD)
            decisions = Buffer(DECISION_BYTES + 19, fill=0xEE)
            if operation == 0:
                raw = Buffer(text.encode() if isinstance(text, str) else text)
                result = call(self.module, "process", self.state, self.starts.state, self.stops.state,
                              self.counter, kind & 255, raw, now, argument, delay, output, work, decisions)
                raw.assert_canaries()
            elif operation in (1, 2):
                result = call(self.module, "advance" if operation == 1 else "mark_model_complete",
                              self.state, self.starts.state, self.stops.state, self.counter, now,
                              output, work, decisions)
            elif operation == 3:
                result = call(self.module, "finish", self.state, self.starts.state, self.stops.state,
                              emit, reason, output)
            else:
                result = call(self.module, "complete_inference", self.state, self.starts.state,
                              self.stops.state, argument, now, output)
            if result:
                raise AssertionError("valid custom-controller operation failed: " + hex(result))
            raw = output.bytes()
            count = word(raw, 0)
            if count > 136:
                raise AssertionError("event count exceeds native fixed bound")
            events = [list(struct.unpack_from("<4Q", raw, 8 + 32 * index)) for index in range(count)]
            if raw[8 + 32 * count:] != bytes([0xCC]) * (len(raw) - 8 - 32 * count):
                raise AssertionError("unused custom-controller event bytes changed")
            if work.bytes()[WORK_BYTES:] != bytes([0xDD]) * 17:
                raise AssertionError("native work overflow")
            if decisions.bytes()[DECISION_BYTES:] != bytes([0xEE]) * 19:
                raise AssertionError("native stop decisions overflow")
            for buffer in (output, work, decisions):
                buffer.assert_canaries()
        elif operation in (4, 5, 6, 7):
            result = call(self.module, {4: "reset", 5: "cleanup", 6: "apply_realtime_mode",
                                       7: "configure_model_gate"}[operation],
                          self.state, self.starts.state, self.stops.state)
        elif operation == 8:
            result = 0
        else:
            raise ValueError("unknown custom-controller operation")
        self.check()
        return [result, events]

    def query(self, name, size):
        states = self.state.bytes(), self.starts.state.bytes(), self.stops.state.bytes()
        output = Buffer(size + 17, fill=0xCC)
        result = call(self.module, name, self.state, self.starts.state, self.stops.state, output)
        if result:
            raise AssertionError("custom-controller query failed: " + name + " " + hex(result))
        if states != (self.state.bytes(), self.starts.state.bytes(), self.stops.state.bytes()):
            raise AssertionError("query mutated controller state")
        if output.bytes()[size:] != bytes([0xCC]) * 17:
            raise AssertionError("query output tail changed")
        output.assert_canaries()
        return list(struct.unpack_from("<" + str(size // 8) + "Q", output.bytes()))

    def next_request(self):
        output = Buffer(25, fill=0xCC)
        before = self.counter.bytes()
        result = call(self.module, "counter_value", self.counter, output)
        if result or before != self.counter.bytes() or output.bytes()[8:] != bytes([0xCC]) * 17:
            raise AssertionError("request counter query failed or mutated storage")
        output.assert_canaries()
        return word(output.bytes(), 0)

    def snapshot(self):
        raw = self.state.bytes()
        flags = call(self.module, "state_flags", self.state, self.starts.state, self.stops.state)
        if flags & 0x80000000:
            raise AssertionError("joint custom-controller state invalid: " + hex(flags))
        resolvers = call(self.module, "resolves_proposals", self.state, self.starts.state, self.stops.state)
        timers = [word(raw, at) if flags & present else 0 for at, present in (
            (64, 128), (72, 256), (80, 512), (88, 1024), (96, 2048))]
        header = [word(raw, at) for at in (8, 16, 24, 32, 40, 48)]
        header += [flags, *timers, resolvers & 1, (resolvers >> 1) & 1,
                   *self.query("deadline", 16), *self.query("pending_inference", 16)]
        self.check()
        return [header, self.starts.snapshot(), self.stops.snapshot(), self.next_request()]


class ControllerCustomNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("turns/controller_custom")
        cls.full = load_module("turns/start_full")
        cls.stops_module = load_module("core/turn_stop")
        path = HERE / "data/controller_custom_original_golden.json"
        cls.receipt = json.loads(path.with_suffix(".receipt.json").read_text())
        if cls.receipt["schema"] != "pipecat.hia.controller_custom_golden_receipt.v1":
            raise AssertionError("custom-controller golden receipt schema mismatch")
        if digest(path) != cls.receipt["golden_sha256"]:
            raise AssertionError("mandatory original custom-controller observations changed")
        for relative, expected in cls.receipt["sources"].items():
            if digest(ROOT / relative) != expected:
                raise AssertionError("custom-controller observations stale: " + relative)
        oracle = cls.receipt["oracle_receipt"]
        if oracle["schema"] != "pipecat.hia.controller_custom_oracle.v1":
            raise AssertionError("custom-controller corpus lacks actual-Rust provenance")
        for relative, expected in oracle["original_sources"].items():
            if cls.receipt["sources"][relative] != expected:
                raise AssertionError("custom-controller original identities disagree")
        cls.golden = json.loads(path.read_text())
        if cls.golden["schema"] != "pipecat.hia.controller_custom_original_observations.v1":
            raise AssertionError("custom-controller observation schema mismatch")
        live = os.environ.get("PIPECAT_CONTROLLER_CUSTOM_ORACLE")
        cls.original = Original(live) if live else None

    def make(self, config=None, starts=None, stops=(), seed=1, counter=None):
        return Native(self.module, self.full, self.stops_module, config, starts, stops, seed, counter)

    def test_original_controller_sequences_and_all_observable_state(self):
        for case in self.golden["sequences"]:
            native = self.make(case["config"], case["starts"], case["stops"], case["seed"])
            self.assertEqual(native.snapshot(), case["initial"], case["name"])
            handle = None
            if self.original:
                self.original.seed(case["seed"])
                handle = self.original.init(case["config"], case["starts"], case["stops"])
            try:
                if self.original:
                    self.assertTrue(handle, case["name"])
                    self.assertEqual(self.original.snapshot(handle), case["initial"], case["name"])
                for index, (inputs, expected, snapshot) in enumerate(case["steps"]):
                    context = case["name"] + " step " + str(index) + " " + str(inputs[:2])
                    self.assertEqual(native.step(inputs), expected, context)
                    self.assertEqual(native.snapshot(), snapshot, context)
                    if self.original:
                        self.assertEqual(self.original.step(handle, inputs), expected, context)
                        self.assertEqual(self.original.snapshot(handle), snapshot, context)
            finally:
                if self.original and handle:
                    self.original.module.cc_oracle_drop(handle)

    def test_shared_request_counter_interleavings_and_wrap(self):
        for case in self.golden["interleavings"]:
            natives, handles = [], []
            if self.original:
                self.original.seed(case["seed"])
            for item in case["controllers"]:
                natives.append(self.make(item["config"], item["starts"], item["stops"], case["seed"],
                                         natives[0].counter if natives else None))
                if self.original:
                    handles.append(self.original.init(item["config"], item["starts"], item["stops"]))
            try:
                self.assertEqual([native.snapshot() for native in natives], case["initial"])
                if self.original:
                    self.assertEqual([self.original.snapshot(handle) for handle in handles], case["initial"])
                for actor, inputs, expected, snapshots in case["steps"]:
                    self.assertEqual(natives[actor].step(inputs), expected, case["name"])
                    self.assertEqual([native.snapshot() for native in natives], snapshots, case["name"])
                    if self.original:
                        self.assertEqual(self.original.step(handles[actor], inputs), expected)
                        self.assertEqual([self.original.snapshot(handle) for handle in handles], snapshots)
            finally:
                for handle in handles:
                    self.original.module.cc_oracle_drop(handle)

    def test_native_build_and_closed_composition(self):
        subprocess.run([sys.executable, "-I", "-B", str(ROOT / "hia/turns/generate_controller_custom.py"), "--check"],
                       check=True, capture_output=True, text=True)
        claims = self.module.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for name in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertFalse(claims[name])
        self.assertEqual(self.receipt["sequence_count"], 101)
        self.assertEqual(self.receipt["step_count"], 6674)
        self.assertEqual(self.receipt["interleaving_count"], 2)
        self.assertEqual(self.receipt["interleaving_steps"], 18)
        public = {name for name, value in self.module.hia_receipt["signatures"].items() if value["borrowed"]}
        expected = {"pc_cc_" + name for name in ("counter_init", "counter_value", "init", "init_default",
            "process", "advance", "mark_model_complete", "finish", "complete_inference", "cleanup", "reset",
            "apply_realtime_mode", "configure_model_gate", "state_flags", "resolves_proposals",
            "pending_inference", "deadline", "phrase")}
        self.assertEqual(public, expected)



    def assert_atomic(self, operation, expected, buffers):
        before = [buffer.bytes() for buffer in buffers]
        self.assertEqual(operation(), expected)
        self.assertEqual([buffer.bytes() for buffer in buffers], before)
        for buffer in buffers:
            buffer.assert_canaries()

    def pending(self, *, completion=True, seed=1):
        policies = [stop_strategy(0, 0, False, True)]
        if completion:
            policies.append(stop_strategy(3))
        native = self.make([0, 0, 0, 100, 8], [strategy(2, 3)], policies, seed)
        self.assertEqual(native.step(step(kind=7, text="words")),
                         [0, [[4, 1, 1, 0], [6, seed, 0, 1]]])
        return native

    def test_immediate_decision_suppresses_notification_after_consuming_id(self):
        deferred = stop_strategy(0, 0, False, True)
        immediate = stop_strategy(0, 0, False)
        first = self.make([0, 0, 0, 100, 8], [strategy(2, 3)], [deferred, immediate])
        second = self.make([0, 0, 0, 100, 8], [strategy(2, 3)], [immediate, deferred])
        for native in (first, second):
            self.assertEqual(native.step(step(kind=7, text="words")),
                             [0, [[4, 1, 1, 0], [5, 1, 1, 0]]])
            self.assertEqual(native.query("pending_inference", 16), [0, 0])
        self.assertEqual((first.next_request(), second.next_request()), (2, 1))

    def test_rejected_correlated_completions_preserve_all_runtime_and_counter(self):
        for completion in (False, True):
            native = self.pending(completion=completion)
            buffers = [native.state, native.starts.state, native.stops.state, native.counter]
            before = [buffer.bytes() for buffer in buffers]
            self.assertEqual(native.step(step(operation=9, now=999, argument=77)), [0, []])
            self.assertEqual([buffer.bytes() for buffer in buffers], before)
            if not completion:
                self.assertEqual(native.step(step(operation=9, now=999, argument=1)), [0, []])
                self.assertEqual([buffer.bytes() for buffer in buffers], before)
            else:
                self.assertEqual(native.step(step(operation=9, now=1, argument=1)),
                                 [0, [[5, 1, 4, 0]]])
                before = [buffer.bytes() for buffer in buffers]
                self.assertEqual(native.step(step(operation=9, now=999, argument=1)), [0, []])
                self.assertEqual([buffer.bytes() for buffer in buffers], before)

    def test_custom_model_completion_and_watchdog_event_phases(self):
        wake = strategy(5, timeout=50, phrases=["wake"])
        native = self.make([10, 0, 0, 100, 27], [wake, strategy(1), strategy(2, 3)],
                           [stop_strategy(1, wait=False)])
        for values in [step(kind=7, text="wake", now=1), step(kind=1, now=2), step(kind=2, now=3)]:
            native.step(values)
        self.assertEqual(native.step(step(operation=2, now=52)),
                         [0, [[5, 1, 2, 0], [3, 0, 0, 0]]])
        watchdog = self.make([0, 0, 0, 0, 8], [strategy(2, 3)],
                            [stop_strategy(0, 0, False, True), stop_strategy(3)])
        self.assertEqual(watchdog.step(step(kind=7, text="words")),
                         [0, [[4, 1, 1, 0], [6, 1, 0, 1], [5, 1, 5, 0]]])
        self.assertEqual(watchdog.query("pending_inference", 16), [0, 0])

    def test_invalid_inputs_and_each_scratch_capacity_are_atomic(self):
        native = self.pending()
        text = Buffer(b"words")
        events, work, decisions = Buffer(EVENT_BYTES, fill=0xCC), Buffer(WORK_BYTES, fill=0xDD), Buffer(DECISION_BYTES, fill=0xEE)
        for kind, payload, event_size, work_size, decision_size, expected in [
            (17, text, EVENT_BYTES, WORK_BYTES, DECISION_BYTES, ARG),
            (MAX & 0xffffffff, text, EVENT_BYTES, WORK_BYTES, DECISION_BYTES, ARG),
            (7, Buffer(b"\xff"), EVENT_BYTES, WORK_BYTES, DECISION_BYTES, UTF8),
            (7, text, EVENT_BYTES - 1, WORK_BYTES, DECISION_BYTES, CAPACITY),
            (7, text, EVENT_BYTES, WORK_BYTES - 1, DECISION_BYTES, CAPACITY),
            (7, text, EVENT_BYTES, WORK_BYTES, DECISION_BYTES - 1, CAPACITY),
        ]:
            events, work, decisions = Buffer(event_size, fill=0xCC), Buffer(work_size, fill=0xDD), Buffer(decision_size, fill=0xEE)
            buffers = [native.state, native.starts.state, native.stops.state, native.counter,
                       payload, events, work, decisions]
            self.assert_atomic(lambda: call(self.module, "process", native.state, native.starts.state,
                native.stops.state, native.counter, kind, payload, MAX, 0, 0, events, work, decisions),
                expected, buffers)
        self.assertEqual(native.query("pending_inference", 16), [1, 1])
        self.assertEqual(native.next_request(), 2)

    def test_nontranscript_malformed_text_is_ignored_inside_native_composition(self):
        first, second = self.pending(), self.pending()
        self.assertEqual(first.step(step(kind=0, text=b"\xff", now=1)),
                         second.step(step(kind=0, text="", now=1)))
        self.assertEqual(first.snapshot(), second.snapshot())
        self.assertEqual(first.step(step(kind=16, text=b"\xc0\x80", now=2)),
                         second.step(step(kind=16, text="", now=2)))
        self.assertEqual(first.snapshot(), second.snapshot())

    def test_invalid_joint_states_reject_all_controller_operations_atomically(self):
        corruptions = [
            ("state", 112, 0), ("state", 120, 2), ("state", 136, 1),
            ("starts", 16, 1), ("stops", 32, 1), ("stops", 16, 0),
            ("stops", 24, 1), ("stops", 40, 999), ("stops", 0, 0),
        ]
        for owner, offset, value in corruptions:
            native = self.pending()
            target = {"state": native.state, "starts": native.starts.state, "stops": native.stops.state}[owner]
            C.memmove(target.ptr.value + offset, struct.pack("<Q", value), 8)
            text, events = Buffer(b"words"), Buffer(EVENT_BYTES, fill=0xCC)
            work, decisions, output = Buffer(WORK_BYTES, fill=0xDD), Buffer(DECISION_BYTES, fill=0xEE), Buffer(50, fill=0xAB)
            common = (native.state, native.starts.state, native.stops.state)
            operations = [
                lambda: call(self.module, "process", *common, native.counter, 7, text, 1, 0, 0, events, work, decisions),
                lambda: call(self.module, "advance", *common, native.counter, 1, events, work, decisions),
                lambda: call(self.module, "mark_model_complete", *common, native.counter, 1, events, work, decisions),
                lambda: call(self.module, "finish", *common, False, 6, events),
                lambda: call(self.module, "complete_inference", *common, 1, 1, events),
                lambda: call(self.module, "pending_inference", *common, output),
                lambda: call(self.module, "deadline", *common, output),
                lambda: call(self.module, "phrase", *common, 0, 0, output),
            ]
            operations += [lambda name=name: call(self.module, name, *common) for name in
                           ("cleanup", "reset", "apply_realtime_mode", "configure_model_gate",
                            "state_flags", "resolves_proposals")]
            buffers = [*common, native.counter, text, events, work, decisions, output]
            for operation in operations:
                self.assert_atomic(operation, STATE, buffers)

    def test_counter_failures_preserve_pending_controller_and_outputs(self):
        native = self.pending()
        C.memset(native.counter.ptr, 0, 8)
        events, work, decisions, text = Buffer(EVENT_BYTES, fill=1), Buffer(WORK_BYTES, fill=2), Buffer(DECISION_BYTES, fill=3), Buffer(b"")
        common = (native.state, native.starts.state, native.stops.state)
        buffers = [*common, native.counter, events, work, decisions, text]
        self.assert_atomic(lambda: call(self.module, "process", *common, native.counter, 0,
                                       text, 1000, 0, 0, events, work, decisions), STATE, buffers)
        for name in ("advance", "mark_model_complete"):
            self.assert_atomic(lambda: call(self.module, name, *common, native.counter, 1000,
                                           events, work, decisions), STATE, buffers)
        output = Buffer(16, fill=4)
        self.assert_atomic(lambda: call(self.module, "counter_value", native.counter, output),
                           STATE, [native.counter, output])
        short = Buffer(15, fill=5)
        self.assert_atomic(lambda: call(self.module, "counter_init", short, 1), CAPACITY, [short])

    def test_binding_resets_runtime_and_constructor_failures_are_atomic(self):
        native = self.pending()
        targets = [Buffer(143, fill=0xA5), Buffer(181, fill=0xA5)]
        valid = Buffer(struct.pack("<5Q", 10, 20, 3, 100, 11))
        invalid = Buffer(struct.pack("<5Q", 10, 20, 3, 100, 32))
        for target, config, expected in [(targets[0], valid, CAPACITY), (targets[1], invalid, ARG),
                                         (targets[1], Buffer(b""), ARG), (targets[1], Buffer(b"\0" * 41), ARG)]:
            self.assert_atomic(lambda: call(self.module, "init", target, native.starts.state, native.stops.state, config),
                               expected, [target, native.starts.state, native.stops.state, native.counter, config])
        self.assertEqual(call(self.module, "init", native.state, native.starts.state, native.stops.state, valid), 0)
        state, starts, stops, next_id = native.snapshot()
        self.assertEqual((state[5], state[6], state[16:18]), (0, 0, [0, 0]))
        self.assertEqual(starts[0][0], 0)
        self.assertEqual(stops[0][1:6], [0, 0, 0, 20, 3])
        self.assertEqual(next_id, 2)

    def test_failed_model_configuration_and_finish_preserve_pending_request(self):
        native = self.pending(completion=False)
        common = (native.state, native.starts.state, native.stops.state)
        events = Buffer(EVENT_BYTES, fill=0xCC)
        buffers = [*common, native.counter, events]
        self.assert_atomic(lambda: call(self.module, "configure_model_gate", *common), ACTIVE, buffers)
        for reason in (0, 8, 0xffffffff):
            self.assert_atomic(lambda: call(self.module, "finish", *common, True, reason, events), ARG, buffers)
        short = Buffer(EVENT_BYTES - 1, fill=0xCC)
        self.assert_atomic(lambda: call(self.module, "finish", *common, True, 6, short),
                           CAPACITY, [*common, native.counter, short])
        self.assertEqual(native.step(step(operation=5)), [0, []])
        self.assert_atomic(lambda: call(self.module, "configure_model_gate", *common), ANALYZER, buffers)
        analyzer = self.make([10, 20, 3, 100, 11], [], [stop_strategy(1)])
        self.assertEqual(analyzer.step(step(operation=7)), [0, []])
        self.assertEqual(analyzer.snapshot()[0][:5], [0, 20, 3, 100, 27])

    def test_queries_are_atomic_and_copy_original_phrase_bytes(self):
        native = self.make([10, 0, 0, 100, 8], [strategy(5, timeout=50, phrases=[" İ "])], [])
        common = (native.state, native.starts.state, native.stops.state)
        short = Buffer(15, fill=0xCC)
        for name in ("deadline", "pending_inference"):
            self.assert_atomic(lambda: call(self.module, name, *common, short), CAPACITY, [*common, short])
        self.assert_atomic(lambda: call(self.module, "phrase", *common, 1, 0, short), ARG, [*common, short])
        phrase_short = Buffer(3, fill=0xCC)
        self.assert_atomic(lambda: call(self.module, "phrase", *common, 0, 0, phrase_short),
                           CAPACITY, [*common, phrase_short])
        output = Buffer(20, fill=0xCC)
        before = [buffer.bytes() for buffer in common]
        self.assertEqual(call(self.module, "phrase", *common, 0, 0, output), 4)
        self.assertEqual(output.bytes(), " İ ".encode() + bytes([0xCC]) * 16)
        self.assertEqual([buffer.bytes() for buffer in common], before)
        counter_short = Buffer(7, fill=0xCC)
        self.assert_atomic(lambda: call(self.module, "counter_value", native.counter, counter_short),
                           CAPACITY, [native.counter, counter_short])

    def test_borrowed_eight_range_alias_null_extent_and_overflow_are_atomic(self):
        native = self.pending()
        text, events, work, decisions = Buffer(b"words"), Buffer(EVENT_BYTES, fill=1), Buffer(WORK_BYTES, fill=2), Buffer(DECISION_BYTES, fill=3)
        buffers = [native.state, native.starts.state, native.stops.state, native.counter, text, events, work, decisions]
        base = []
        for buffer in buffers[:4]:
            base.extend((buffer.ptr, buffer.size))
        base += [7, text.ptr, text.size, 999, 0, 0, events.ptr, events.size, work.ptr, work.size, decisions.ptr, decisions.size]
        for position in (0, 2, 4, 6, 9, 14, 16, 18):
            arguments = list(base)
            arguments[position] = C.c_void_p()
            self.assert_atomic(lambda: self.module.pc_cc_process(*arguments), 2 << 32, buffers)
            arguments = list(base)
            arguments[position + 1] = 1048577
            self.assert_atomic(lambda: self.module.pc_cc_process(*arguments), 1 << 32, buffers)
        for index, value, expected in [(18, work.ptr, 4), (6, text.ptr, 4),
                                        (0, C.c_void_p(MAX - 5), 3), (9, native.state.ptr, 4)]:
            arguments = list(base)
            arguments[index] = value
            self.assert_atomic(lambda: self.module.pc_cc_process(*arguments), expected << 32, buffers)

    def test_unaligned_all_state_counter_and_scratch_ranges(self):
        original = self.make([10, 0, 0, 100, 8], [strategy(2, 3)], [stop_strategy(0, 0, False, True), stop_strategy(3)])
        expected = self.make([10, 0, 0, 100, 8], [strategy(2, 3)], [stop_strategy(0, 0, False, True), stop_strategy(3)])
        expected_events = expected.step(step(kind=7, text="words", now=1))[1]
        values = [original.state.bytes(), original.starts.state.bytes(), original.stops.state.bytes(), original.counter.bytes(),
                  b"words", bytes([0xCC]) * EVENT_BYTES, bytes([0xDD]) * WORK_BYTES, bytes([0xEE]) * DECISION_BYTES]
        allocations = [C.create_string_buffer(b"\x71" + value + b"\x92") for value in values]
        pointers = [C.c_void_p(C.addressof(allocation) + 1) for allocation in allocations]
        arguments = []
        for index in range(4):
            arguments += [pointers[index], len(values[index])]
        arguments += [7, pointers[4], len(values[4]), 1, 0, 0]
        for index in (5, 6, 7):
            arguments += [pointers[index], len(values[index])]
        self.assertEqual(self.module.pc_cc_process(*arguments), 0)
        for allocation, value in zip(allocations, values):
            self.assertEqual(allocation.raw[0], 0x71)
            self.assertEqual(allocation.raw[len(value) + 1], 0x92)
        for index, buffer in enumerate([expected.state, expected.starts.state, expected.stops.state, expected.counter]):
            self.assertEqual(C.string_at(pointers[index], len(values[index])), buffer.bytes())
        output = C.string_at(pointers[5], len(values[5]))
        count = word(output, 0)
        self.assertEqual([list(struct.unpack_from("<4Q", output, 8 + 32 * i)) for i in range(count)], expected_events)

    def test_delivery_delay_budget_clamp_and_native_saturation_order(self):
        native = self.make([1, 20, 3, 100, 11], None, [stop_strategy(0, 0, True)])
        native.step(step(kind=1))
        native.step(step(kind=7, text="words", now=1))
        self.assertEqual(native.step(step(kind=2, now=2), delay=5), [0, []])
        self.assertEqual(native.query("deadline", 16), [1, 14])
        self.assertEqual(native.step(step(operation=1, now=13)), [0, []])
        self.assertEqual(native.step(step(operation=1, now=14)), [0, [[5, 1, 1, 0]]])
        native.step(step(operation=4))
        native.step(step(kind=1))
        native.step(step(kind=7, text="words", now=1))
        self.assertEqual(native.step(step(kind=2, now=2), delay=MAX), [0, [[5, 1, 1, 0]]])
        saturated = self.make([0, 0, 0, 100, 8],
            [strategy(5, timeout=1, phrases=["wake"])], [stop_strategy(0, 0, False)])
        self.assertEqual(saturated.step(step(kind=7, text="wake", now=MAX)),
                         [0, [[2, 0, 0, 0], [4, 1, 1, 0], [5, 1, 1, 0], [3, 0, 0, 0]]])
        self.assertEqual(saturated.query("deadline", 16), [0, 0])


if __name__ == "__main__":
    unittest.main()
