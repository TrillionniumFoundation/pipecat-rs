"""Execute HIA core against original Rust contracts and independent state traces.

Reference state in these tests is never a runtime implementation or fallback.
"""
from __future__ import annotations
import ctypes as C
from collections import OrderedDict, deque
import json
from pathlib import Path
import random
import re
import struct
import unittest
from native import Buffer, load_module

ROOT = Path(__file__).resolve().parents[2]
KINDS = json.loads((ROOT / "hia/core/frame_kinds.json").read_text())["kinds"]
KIND = {entry["variant"]: entry["id"] for entry in KINDS}
INVALID = 0xFFFFFFFF

def rust_match_map(method, value_pattern, converter):
    source = (ROOT / "rust/crates/pipecat-core/src/frame_contract.rs").read_text()
    body = source.split("pub fn " + method, 1)[1].split("\n    pub fn ", 1)[0]
    result = {}
    for line in body.splitlines():
        if "=>" not in line:
            continue
        pattern, value = line.split("=>", 1)
        found = re.search(value_pattern, value)
        if found:
            for name in re.findall(r"Self::(\w+)", pattern):
                result[name] = converter(found.group(1))
    return result

class FrameNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("core/frames")

    def test_all_179_variants_match_original_rust_classification(self):
        priorities = rust_match_map("priority", r"FramePriority::(\w+)",
                                    {"Start": 0, "System": 1, "Normal": 2}.__getitem__)
        interruptible = rust_match_map("default_interruptible", r"(true|false)",
                                       lambda value: value == "true")
        classes = rust_match_map("source_class_name", r'"([^"]+)"', str)
        source = (ROOT / "rust/crates/pipecat-core/src/frames.rs").read_text()
        body = source.split("pub enum FrameData {", 1)[1].split("\n}\n", 1)[0]
        variants = re.findall(r"^    ([A-Z][A-Za-z0-9_]*)[({, ]", body, re.M)
        self.assertEqual(len(variants), 179)
        self.assertEqual([entry["variant"] for entry in KINDS], variants)
        self.assertEqual(set(KIND), set(priorities))
        self.assertEqual(set(KIND), set(interruptible))
        for entry in KINDS:
            name, kind = entry["variant"], entry["id"]
            with self.subTest(variant=name):
                self.assertEqual(self.module.frame_priority(kind), priorities[name])
                self.assertEqual(self.module.frame_default_interruptible(kind), interruptible[name])
                self.assertEqual(self.module.frame_is_system(kind), priorities[name] != 2)
                self.assertEqual(entry["source_class"], classes[name])

    def test_semantic_sets_include_detailed_and_framework_variants(self):
        sets = {
            "frame_is_start": {"Start", "StartDetailed"},
            "frame_is_cancel": {"Cancel", "CancelDetailed"},
            "frame_is_terminal": {"End", "EndDetailed", "Stop", "Cancel", "CancelDetailed"},
            "frame_is_dtmf": {"InputDtmf", "OutputDtmf", "OutputDtmfUrgent", "OutputDtmfSequence", "OutputDtmfUrgentSequence"},
            "frame_is_error": {"Error", "ErrorDetailed", "FatalError"},
            "frame_is_interruption": {"Interruption"},
            "frame_sealed_control": {"Cancel", "CancelDetailed", "Interruption", "InterruptionWorker", "ProcessorResume", "ProcessorResumeUrgent", "ProcessorResumeTarget", "ProcessorPauseUrgent"},
        }
        for fn_name, names in sets.items():
            fn = getattr(self.module, fn_name)
            actual = {name for name, kind in KIND.items() if fn(kind) == 1}
            self.assertEqual(actual, names, fn_name)
        for name in ("EndWorker", "StopWorker", "CancelWorker"):
            self.assertEqual(self.module.frame_is_terminal(KIND[name]), 0)

    def test_invalid_kind_is_rejected(self):
        functions = ("frame_properties", "frame_priority", "frame_default_interruptible",
                     "frame_is_terminal", "frame_sealed_control", "frame_is_start",
                     "frame_is_cancel", "frame_is_dtmf", "frame_is_error",
                     "frame_is_interruption", "frame_is_system")
        for fn in functions:
            for value in (0, 180, 255, 65535, 0x7FFFFFFF, 0xFFFFFFFF):
                self.assertEqual(getattr(self.module, fn)(value), INVALID, (fn, value))

    def test_direction_is_an_involution_with_explicit_domain(self):
        for value in (0, 1):
            result = self.module.frame_reverse_direction(value)
            self.assertEqual(result, 1 - value)
            self.assertEqual(self.module.frame_reverse_direction(result), value)
        for value in (2, 3, 0xFFFFFFFF):
            self.assertEqual(self.module.frame_reverse_direction(value), INVALID)

    def test_realtime_update_requires_actual_context_and_non_speculative_detail(self):
        for name, kind in KIND.items():
            for speculative in (0, 1):
                for metadata_true in (0, 1):
                    expected = bool(metadata_true) and (name == "LlmContext" or
                                                       (name == "LlmContextDetailed" and not speculative))
                    self.assertEqual(self.module.frame_realtime_context_update(kind, speculative, metadata_true),
                                     expected, (name, speculative, metadata_true))
        for args in ((0, 0, 0), (180, 0, 1), (1, 2, 1), (1, 0, 2)):
            self.assertEqual(self.module.frame_realtime_context_update(*args), INVALID)

def words(values, length=12):
    values = list(values)
    return struct.pack("<" + str(length) + "Q", *(values + [0] * (length - len(values))))


class NativeQueue:
    """Only FFI transport/allocation. Every queue decision runs in HIA."""

    def __init__(self, normal=8, system=8, *, registry=None, epochs=None):
        self.module = load_module("core/queue")
        self.state = Buffer(self.module.queue_state_bytes(normal, system), fill=0xA5)
        self.registry = registry or Buffer(8224, fill=0xA5)
        self.epochs = epochs or Buffer(16, fill=0xA5)
        request = Buffer(words([0, normal, system]))
        assert self.module.queue_init(request.ptr, request.size, self.state.ptr, self.state.size) == 0
        if registry is None:
            assert self.module.queue_registry_init(self.registry.ptr, self.registry.size) == 0
        if epochs is None:
            assert self.module.queue_epochs_init(self.epochs.ptr, self.epochs.size) == 0

    def step(self, values):
        request = Buffer(words(values))
        response = Buffer(128, fill=0xCC)
        original = request.bytes()
        result = self.module.queue_step(request.ptr, request.size, self.state.ptr, self.state.size,
                                        self.registry.ptr, self.registry.size, self.epochs.ptr, self.epochs.size,
                                        response.ptr, response.size)
        assert request.bytes() == original
        for buf in (request, response, self.state, self.registry, self.epochs):
            buf.assert_canaries()
        return result, struct.unpack("<16Q", response.bytes())

    def send(self, kind, identity, *, handle=None, direction=0, interruptible=2,
             origin=None, token=0, sibling=None):
        return self.step([1, identity if handle is None else handle, identity,
                          KIND[kind] if isinstance(kind, str) else kind, direction, interruptible,
                          int(origin is not None), origin or 0, token,
                          int(sibling is not None), sibling or 0])


class ReferenceEpochs:
    def __init__(self):
        self.next = 1


class ReferenceRegistry:
    def __init__(self, epochs=None):
        self.epochs = epochs or ReferenceEpochs()
        self.generation = 0
        self.cache = OrderedDict()

    def reserve(self, identity, token):
        epoch = token or self.cache.get(identity, 0)
        if not epoch:
            epoch = self.epochs.next
            if epoch == (1 << 64) - 1:
                return 0
            self.epochs.next += 1
        self.generation = max(self.generation, epoch)
        if identity is not None:
            self.cache[identity] = epoch
            if len(self.cache) > 512:
                self.cache.popitem(last=False)
        return epoch


class ReferenceQueue:
    """Independent deque/set model of queue.rs, with explicit caller locking."""

    def __init__(self, normal=8, system=8, registry=None):
        self.capacities = [1, system, normal]
        self.lanes = [deque(), deque(), deque()]
        self.registry = registry or ReferenceRegistry()
        self.generation = self.dropped = 0
        self.paused = self.system_busy = self.normal_busy = self.closed = False
        self.interruptions = deque()
        self.interruption_ids = set()
        self.priorities = rust_match_map("priority", r"FramePriority::(\w+)",
                                         {"Start": 0, "System": 1, "Normal": 2}.__getitem__)
        self.interruptible = rust_match_map("default_interruptible", r"(true|false)",
                                            lambda value: value == "true")
        self.names = {value: key for key, value in KIND.items()}

    def remember(self, identity):
        self.interruption_ids.add(identity)
        self.interruptions.append(identity)
        if len(self.interruptions) > 512:
            self.interruption_ids.discard(self.interruptions.popleft())

    def reset_before(self, cutoff):
        count = len(self.lanes[2])
        self.lanes[2] = deque(item for item in self.lanes[2] if item[5] >= cutoff or not item[4])
        return count - len(self.lanes[2])

    def step(self, values):
        request = list(values) + [0] * (12 - len(values))
        op = request[0]
        output = [0] * 16
        status = 0
        if op == 1:
            _, handle, identity, kind, direction, interruptible, has_origin, origin, token, has_sibling, sibling, _ = request
            name = self.names[kind]
            priority = self.priorities[name]
            interruptible = int(self.interruptible[name]) if interruptible == 2 else interruptible
            key = min(identity, sibling) if has_sibling else identity
            if self.closed:
                status = 2
            elif name == "Interruption" and (key in self.interruption_ids or (token and token <= self.generation)):
                pass
            elif len(self.lanes[priority]) >= self.capacities[priority]:
                status = 1
            else:
                epoch = origin if has_origin else self.registry.generation
                admit = True
                if name == "Interruption":
                    epoch = self.registry.reserve(key, token)
                    if not epoch:
                        status, admit = 6, False
                    else:
                        self.remember(key)
                        output[6] = epoch
                        if epoch <= self.generation:
                            admit = False
                        else:
                            self.generation = epoch
                            output[7] = self.reset_before(epoch)
                            self.dropped = (self.dropped + output[7]) & ((1 << 64) - 1)
                if admit:
                    self.lanes[priority].append((handle, identity, kind, direction, interruptible, epoch))
                    output[6] = epoch
        elif 2 <= op <= 5:
            lane = None
            if op == 5:
                if not self.paused and not self.system_busy and not self.lanes[0] and not self.lanes[1] and self.lanes[2]:
                    lane = 2
            elif self.lanes[0]:
                lane = 0
            elif op != 3 and self.lanes[1]:
                lane = 1
            elif op == 2 and self.lanes[2]:
                lane = 2
            if lane is None:
                status = 2 if self.closed else 3
            else:
                output[0] = 1
                output[1:7] = self.lanes[lane].popleft()
                if lane == 0:
                    output[6] = self.generation
                if op in (3, 4):
                    self.system_busy = True
                elif op == 5:
                    self.normal_busy = True
        elif op == 6:
            self.system_busy = False
        elif op == 7:
            self.normal_busy = False
        elif op == 8:
            self.paused = bool(request[1])
        elif op == 9:
            self.closed = True
        elif op == 10:
            output[7] = self.reset_before(request[1])
        elif op == 11:
            identity = request[2] if request[11] else None
            epoch = self.registry.reserve(identity, request[8])
            if not epoch:
                status = 6
            else:
                if identity is not None:
                    self.remember(identity)
                self.generation = max(self.generation, epoch)
                output[6], output[7] = epoch, self.reset_before(epoch)
        elif op == 12:
            output[7] = len(self.lanes[2])
            self.lanes[2].clear()
        output[8] = sum(map(len, self.lanes))
        output[9] = self.generation
        output[10] = self.dropped
        output[11] = int(output[8] == 0 and not self.system_busy and not self.normal_busy)
        output[12] = int(any(not item[4] for item in self.lanes[2]))
        output[13:16] = [int(self.system_busy), int(self.normal_busy), int(self.closed)]
        return status, tuple(output)


class QueueNativeTests(unittest.TestCase):
    def assert_step(self, native, reference, request):
        actual = native.step(request)
        expected = reference.step(request)
        self.assertEqual(actual, expected, request)
        return actual

    def test_stable_start_system_normal_priority_and_reserved_capacity(self):
        native, reference = NativeQueue(2, 2), ReferenceQueue(2, 2)
        for identity, name in enumerate(("Text", "BotStartedSpeaking", "Text", "Start", "UserStartedSpeaking"), 1):
            self.assert_step(native, reference, [1, identity, identity, KIND[name], 0, 2])
        before = (native.state.bytes(), native.registry.bytes(), native.epochs.bytes())
        result = self.assert_step(native, reference, [1, 10, 10, KIND["Text"], 0, 2])
        self.assertEqual(result[0], 1)
        self.assertEqual(before, (native.state.bytes(), native.registry.bytes(), native.epochs.bytes()))
        ids = []
        for _ in range(5):
            status, response = self.assert_step(native, reference, [2])
            self.assertEqual(status, 0)
            ids.append(response[2])
        self.assertEqual(ids, [4, 2, 5, 1, 3])
        self.assertEqual(self.assert_step(native, reference, [2])[0], 3)
        self.assertEqual(native.step([13])[1][11], 1)

    def test_normal_backpressure_cannot_block_control_or_start_lane(self):
        q = NativeQueue(1, 1)
        self.assertEqual(q.send("Text", 1)[0], 0)
        self.assertEqual(q.send("Text", 2)[0], 1)
        self.assertEqual(q.send("Cancel", 3)[0], 0)
        self.assertEqual(q.send("Cancel", 4)[0], 1)
        self.assertEqual(q.send("Start", 5)[0], 0)
        self.assertEqual(q.send("StartDetailed", 6)[0], 1)

    def test_interruption_preserves_overrides_and_post_boundary_work(self):
        q = NativeQueue(8, 8)
        q.send("Text", 1)
        q.send("Text", 2, interruptible=0)
        q.send("End", 3, interruptible=1)
        q.send("EndDetailed", 4)
        q.send("Metrics", 5)
        status, output = q.send("Interruption", 10)
        self.assertEqual((status, output[6], output[7], output[10]), (0, 1, 2, 2))
        q.send("Text", 6)
        self.assertEqual(q.step([10, 1])[1][7], 0)
        ids = [q.step([2])[1][2] for _ in range(5)]
        self.assertEqual(ids, [5, 10, 2, 4, 6])
        q.send("Text", 7, origin=0)
        q.send("Text", 8, origin=5)
        q.send("Text", 9, interruptible=0, origin=0)
        self.assertEqual(q.step([10, 3])[1][7], 1)
        self.assertEqual([q.step([2])[1][2] for _ in range(2)], [8, 9])

    def test_shared_registry_and_broadcast_token_keep_cutoffs_comparable(self):
        a = NativeQueue(8, 8)
        b = NativeQueue(8, 8, registry=a.registry, epochs=a.epochs)
        b.send("Text", 1)
        token = a.send("Interruption", 101, sibling=102)[1][6]
        self.assertEqual(token, 1)
        b.send("Text", 2)
        status, out = b.send("Interruption", 102, sibling=101, token=token)
        self.assertEqual((status, out[6], out[7]), (0, 1, 1))
        b.send("Text", 3)
        self.assertEqual(b.send("Interruption", 101, sibling=102, token=token)[1][7], 0)
        self.assertEqual([b.step([2])[1][2] for _ in range(3)], [102, 2, 3])
        # Different lifecycle registries still allocate unique epochs from one process source.
        c = NativeQueue(8, 8, epochs=a.epochs)
        second = c.send("Interruption", 200)[1][6]
        self.assertEqual(second, 2)
        self.assertEqual(a.send("Interruption", 200, token=second)[1][6], 2)

    def test_duplicate_interruption_bypasses_full_system_lane(self):
        q = NativeQueue(2, 1)
        first = q.send("Interruption", 10)[1][6]
        before = (q.state.bytes(), q.registry.bytes(), q.epochs.bytes())
        self.assertEqual(q.send("Interruption", 10, token=first)[0], 0)
        self.assertEqual(before, (q.state.bytes(), q.registry.bytes(), q.epochs.bytes()))
        self.assertEqual(q.send("Interruption", 11)[0], 1)
        self.assertEqual(before, (q.state.bytes(), q.registry.bytes(), q.epochs.bytes()))

    def test_pause_busy_arbitration_and_public_pop_semantics(self):
        q, reference = NativeQueue(), ReferenceQueue()
        for request in ([1, 1, 1, KIND["Text"], 1, 2], [1, 2, 2, KIND["Start"], 0, 2],
                        [5], [3], [5], [6], [8, 1], [5], [2], [8, 0],
                        [1, 3, 3, KIND["Text"], 0, 2], [5], [13], [7], [13]):
            self.assert_step(q, reference, request)
        self.assertEqual(q.step([13])[1][11], 1)
        q.send("Text", 8)
        q.step([8, 1])
        q.step([9])
        self.assertEqual(q.step([5])[0], 2)
        self.assertEqual(q.step([2])[1][2], 8)
        self.assertEqual(q.step([2])[0], 2)
        self.assertEqual(q.send("Text", 9)[0], 2)

    def test_bounded_history_eviction_and_retained_epoch_token(self):
        q, reference = NativeQueue(2, 2), ReferenceQueue(2, 2)
        first_epoch = 0
        for i in range(520):
            _, out = self.assert_step(q, reference, [1, i, i, KIND["Interruption"], 0, 2])
            if i == 0:
                first_epoch = out[6]
            self.assert_step(q, reference, [2])
        before = q.epochs.bytes()
        self.assert_step(q, reference, [1, 0, 0, KIND["Interruption"], 0, 2, 0, 0, first_epoch])
        self.assertEqual(before, q.epochs.bytes())
        # With neither a retained token nor a remembered identity, it is new work.
        _, out = self.assert_step(q, reference, [1, 0, 0, KIND["Interruption"], 0, 2])
        self.assertEqual(out[6], 521)
        self.assertEqual(struct.unpack_from("<Q", q.state.bytes(), 12 * 8)[0], 512)
        self.assertEqual(struct.unpack_from("<Q", q.registry.bytes(), 2 * 8)[0], 512)

    def test_interrupt_now_duplicate_fifo_eviction_matches_set_semantics(self):
        q, reference = NativeQueue(), ReferenceQueue()
        for i in range(530):
            identity = 7 if i % 11 == 0 else i
            self.assert_step(q, reference, [11, 0, identity, 0, 0, 0, 0, 0, 0, 0, 0, 1])
        for identity in (7, 0, 1, 16, 17, 18, 519, 529):
            self.assert_step(q, reference, [1, identity, identity, KIND["Interruption"], 0, 2])
            self.assert_step(q, reference, [2])

    def test_randomized_multi_queue_traces_with_shared_epochs(self):
        for seed in (0x71A, 0xBEEF, 0xC0DE):
            rng = random.Random(seed)
            a, b = NativeQueue(7, 5), NativeQueue(3, 4)
            # Reuse a shared group for b while preserving its independent queue state.
            b.registry, b.epochs = a.registry, a.epochs
            ra = ReferenceQueue(7, 5)
            rb = ReferenceQueue(3, 4, registry=ra.registry)
            native, reference = [a, b], [ra, rb]
            for tick in range(2000):
                target = rng.randrange(2)
                op = rng.choices([1, 2, 3, 4, 5, 6, 7, 8, 10, 11, 12, 13],
                                 weights=[38, 12, 2, 10, 10, 5, 5, 4, 4, 3, 2, 2])[0]
                request = [op] + [0] * 11
                if op == 1:
                    name = rng.choice(("Text", "Text", "End", "Start", "StartDetailed", "Interruption", "Metrics", "OutputAudio", "CancelWorker"))
                    identity = rng.randrange(40)
                    request[1:6] = [tick + 10000, identity, KIND[name], rng.randrange(2), rng.randrange(3)]
                    if rng.randrange(5) == 0:
                        request[6:8] = [1, max(0, ra.registry.generation - rng.randrange(4))]
                    if name == "Interruption" and rng.randrange(4) == 0:
                        request[8] = ra.registry.cache.get(identity, 0)
                    if rng.randrange(6) == 0:
                        request[9:11] = [1, identity + 1]
                elif op == 8:
                    request[1] = rng.randrange(2)
                elif op == 10:
                    request[1] = max(0, ra.registry.generation - rng.randrange(3))
                elif op == 11 and rng.randrange(2):
                    request[2], request[11] = rng.randrange(40), 1
                with self.subTest(seed=seed, tick=tick):
                    self.assert_step(native[target], reference[target], request)
            for n, r in zip(native, reference):
                self.assert_step(n, r, [9])
                while r.lanes[0] or r.lanes[1] or r.lanes[2]:
                    self.assert_step(n, r, [2])
                self.assertEqual(self.assert_step(n, r, [2])[0], 2)

    def test_invalid_input_and_state_reject_before_mutation(self):
        q = NativeQueue()
        for values in ([0], [14], [8, 2], [1, 0, 0, 0], [1, 0, 0, 180],
                       [1, 0, 0, KIND["Text"], 2, 2], [1, 0, 0, KIND["Text"], 0, 3],
                       [1, 0, 0, KIND["Text"], 0, 2, 2], [11] + [0] * 10 + [2]):
            before = (q.state.bytes(), q.registry.bytes(), q.epochs.bytes())
            self.assertEqual(q.step(values)[0], 4)
            self.assertEqual(before, (q.state.bytes(), q.registry.bytes(), q.epochs.bytes()))
        for bad_word, bad_value in ((0, 0), (1, 0), (2, 4097), (3, 2), (4, 9),
                                    (5, 9), (7, 2), (12, 513), (13, 512), (14, 8), (15, 8), (16, 513)):
            corrupt = bytearray(q.state.bytes())
            struct.pack_into("<Q", corrupt, bad_word * 8, bad_value)
            original_state = q.state
            q.state = Buffer(corrupt)
            before = q.state.bytes(), q.registry.bytes(), q.epochs.bytes()
            self.assertEqual(q.step([13])[0], 5)
            self.assertEqual(before, (q.state.bytes(), q.registry.bytes(), q.epochs.bytes()))
            q.state = original_state
        request, response = Buffer(95, fill=0xAA), Buffer(128, fill=0xBB)
        before = q.state.bytes(), q.registry.bytes(), q.epochs.bytes(), response.bytes()
        status = q.module.queue_step(request.ptr, request.size, q.state.ptr, q.state.size,
                                     q.registry.ptr, q.registry.size, q.epochs.ptr, q.epochs.size,
                                     response.ptr, response.size)
        self.assertEqual(status, 4)
        self.assertEqual(before, (q.state.bytes(), q.registry.bytes(), q.epochs.bytes(), response.bytes()))

    def test_init_capacity_extent_and_epoch_exhaustion_are_explicit(self):
        module = load_module("core/queue")
        for normal, system in ((0, 1), (1, 0), (4097, 1), (1, 4097), ((1 << 64) - 1, 1)):
            self.assertEqual(module.queue_state_bytes(normal, system), 0)
            request, state = Buffer(words([0, normal, system])), Buffer(16, fill=0xDA)
            self.assertEqual(module.queue_init(request.ptr, request.size, state.ptr, state.size), 4)
            self.assertEqual(state.bytes(), b"\xDA" * 16)
        self.assertEqual(module.queue_state_bytes(4096, 4096), (1048 + 8193 * 6) * 8)
        q = NativeQueue()
        data = bytearray(q.epochs.bytes())
        struct.pack_into("<Q", data, 8, (1 << 64) - 1)
        q.epochs = Buffer(data)
        before = q.state.bytes(), q.registry.bytes(), q.epochs.bytes()
        self.assertEqual(q.send("Interruption", 10)[0], 6)
        self.assertEqual(before, (q.state.bytes(), q.registry.bytes(), q.epochs.bytes()))


class NativeHealth:
    def __init__(self, usable=True, readonly=False):
        self.module = load_module("core/health")
        self.state = Buffer(48, fill=0xBC)
        request = Buffer(words([int(usable), int(readonly)], 2))
        assert self.module.health_init(request.ptr, request.size, self.state.ptr, self.state.size) == 0

    def step(self, op, value=0, generation=(0, 0, 0)):
        request = Buffer(words([op, value, *generation], 5))
        response = Buffer(48, fill=0xCC)
        original = request.bytes()
        result = self.module.health_step(request.ptr, request.size, self.state.ptr, self.state.size,
                                        response.ptr, response.size)
        assert original == request.bytes()
        for buf in (request, response, self.state):
            buf.assert_canaries()
        return result, struct.unpack("<6Q", response.bytes())

    def generation(self):
        return self.step(4)[1][2:5]


class HealthNativeTests(unittest.TestCase):
    def test_redundant_recovery_invalidates_pre_recovery_provider_outcomes(self):
        health = NativeHealth()
        admitted = health.generation()
        self.assertEqual(admitted, (1, 0, 0))
        status, restored = health.step(1, 1)
        self.assertEqual((status, restored), (0, (1, 0, 1, 0, 1, 0)))
        status, stale = health.step(3, 1, admitted)
        self.assertEqual((status, stale), (0, (0, 0, 1, 0, 1, 0)))
        fresh = health.generation()
        self.assertEqual(health.step(3, 1, fresh), (0, (1, 1, 0, 1, 1, 0)))
        self.assertEqual(health.step(1, 0), (0, (1, 0, 0, 1, 1, 0)))
        self.assertEqual(health.step(1, 1), (0, (1, 1, 1, 2, 2, 0)))

    def test_transition_revision_and_restoration_are_independent(self):
        health = NativeHealth(False)
        self.assertEqual(health.generation(), (0, 0, 0))
        self.assertEqual(health.step(1, 0)[1][1:5], (0, 0, 0, 0))
        self.assertEqual(health.step(1, 1)[1][1:5], (1, 1, 1, 1))
        self.assertEqual(health.step(1, 1)[1][1:5], (0, 1, 1, 2))
        generation = health.generation()
        self.assertEqual(health.step(3, 0, generation), (0, (1, 0, 1, 1, 2, 0)))
        for mismatched in ((0, 1, 2), (1, 0, 2), (1, 1, 1)):
            self.assertEqual(health.step(3, 1, mismatched), (0, (0, 0, 1, 1, 2, 0)))

    def test_readonly_view_controller_and_error_verdict(self):
        health = NativeHealth(True, True)
        self.assertEqual(health.step(1, 0), (0, (0, 0, 1, 0, 0, 1)))
        self.assertEqual(health.step(1, 1), (0, (0, 0, 1, 0, 0, 1)))
        self.assertEqual(health.step(3, 1, health.generation()), (0, (1, 0, 1, 0, 0, 1)))
        self.assertEqual(health.step(2, 0), (0, (1, 1, 0, 1, 0, 1)))
        self.assertEqual(health.step(2, 1), (0, (1, 1, 1, 2, 1, 1)))

    def test_revision_saturates_and_restoration_wrap_matches_atomic_contract(self):
        health = NativeHealth(False)
        state = bytearray(health.state.bytes())
        struct.pack_into("<QQ", state, 16, (1 << 64) - 1, (1 << 64) - 1)
        health.state = Buffer(state)
        self.assertEqual(health.step(1, 1), (0, (1, 1, 1, (1 << 64) - 1, 0, 0)))
        self.assertEqual(health.step(1, 0), (0, (1, 1, 0, (1 << 64) - 1, 0, 0)))

    def test_randomized_generations_and_outcome_admission(self):
        rng = random.Random(0x4845414C)
        for readonly in (False, True):
            health = NativeHealth(True, readonly)
            usable, revision, restoration = 1, 0, 0
            tokens = []
            for _ in range(2500):
                tokens.append((usable, revision, restoration))
                op, value = rng.randrange(1, 5), rng.randrange(2)
                expected = rng.choice(tokens)
                accepted, changed = 1, 0
                assignment = None
                if op == 1:
                    if readonly:
                        accepted = 0
                    else:
                        assignment = value
                elif op == 2:
                    assignment = value
                elif op == 3:
                    if expected != (usable, revision, restoration):
                        accepted = 0
                    elif value and not readonly:
                        assignment = 0
                if assignment is not None:
                    if assignment:
                        restoration = (restoration + 1) & ((1 << 64) - 1)
                    if usable != assignment:
                        usable = assignment
                        revision = min((1 << 64) - 1, revision + 1)
                        changed = 1
                self.assertEqual(health.step(op, value, expected),
                                 (0, (accepted, changed, usable, revision, restoration, int(readonly))))

    def test_invalid_request_and_state_are_atomic(self):
        health = NativeHealth()
        for op, value, token in ((0, 0, (0, 0, 0)), (5, 0, (0, 0, 0)),
                                 (1, 2, (0, 0, 0)), (3, 0, (2, 0, 0))):
            before = health.state.bytes()
            status, response = health.step(op, value, token)
            self.assertEqual(status, 4)
            self.assertEqual(health.state.bytes(), before)
            self.assertEqual(response, (0xCCCCCCCCCCCCCCCC,) * 6)
        for offset, value in ((0, 0), (8, 2), (32, 2)):
            good = health.state
            data = bytearray(good.bytes())
            struct.pack_into("<Q", data, offset, value)
            health.state = Buffer(data)
            self.assertEqual(health.step(4)[0], 5)
            self.assertEqual(health.state.bytes(), bytes(data))
            health.state = good


if __name__ == "__main__":
    unittest.main()
