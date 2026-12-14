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


RUST_WHITESPACE = set(range(9, 14)) | {32, 133, 160, 5760, 8232, 8233, 8239, 8287, 12288} | set(range(8192, 8203))
U64_MAX = (1 << 64) - 1


class NativeTurnStop:
    def __init__(self, strategies, stt=0, vad=200_000_000):
        self.module = load_module("core/turn_stop")
        self.count = len(strategies)
        values = [self.count, stt, vad, 0] + [value for entry in strategies for value in entry]
        request = Buffer(words(values, len(values)))
        self.state = Buffer(self.module.turn_stop_state_bytes(self.count), fill=0xBC)
        assert self.module.turn_stop_init(request.ptr, request.size, self.state.ptr, self.state.size) == 0

    def step(self, values, text=b""):
        request = Buffer(words(values, 8))
        source = Buffer(text.encode() if isinstance(text, str) else text)
        response = Buffer(self.module.turn_stop_response_bytes(self.count), fill=0xCC)
        originals = request.bytes(), source.bytes()
        status = self.module.turn_stop_step(request.ptr, request.size, source.ptr, source.size,
                                           self.state.ptr, self.state.size, response.ptr, response.size)
        assert originals == (request.bytes(), source.bytes())
        for buf in (request, source, self.state, response):
            buf.assert_canaries()
        self.last_response = response.bytes()
        if status:
            return status, None, []
        header = struct.unpack_from("<8Q", self.last_response)
        assert header[0] <= self.count
        decisions = [struct.unpack_from("<4Q", self.last_response, 64 + index * 32)
                     for index in range(header[0])]
        assert self.last_response[64 + 32 * header[0]:] == b"\xCC" * (response.size - 64 - 32 * header[0])
        return status, header, decisions

    def process(self, name, now, *, speaking=False, text=b"", finalized=False, safety=None):
        return self.step([4, now, int(speaking), KIND[name], int(finalized), int(safety is not None), safety or 0], text)


class ReferenceTurnStop:
    def __init__(self, strategies, stt=0, vad=200_000_000):
        self.config = [list(entry) for entry in strategies]
        self.stt, self.vad = stt, vad
        self.now, self.active, self.speaking = 0, False, False
        self.entries = [self.empty() for _ in strategies]
        kinds = {row[0] for row in strategies}
        self.flags = int(2 in kinds) | (int(1 in kinds) << 1) | (int(3 in kinds) << 2)
        self.names = {value: key for key, value in KIND.items()}

    @staticmethod
    def empty():
        return dict(has_text=False, finalized=False, interim=False, vad_stopped=False,
                    model_complete=False, speech=None, stt=None, external=None,
                    external_emit=True, external_speaking=False, fired=False)

    def ready_at(self, config, state):
        kind, timeout, wait, deferred = config
        if state["fired"]:
            return None
        if kind == 0:
            if wait and not state["has_text"]:
                return None
            speech = state["speech"]
            if speech is None:
                return None
            if state["finalized"]:
                return speech
            return None if state["stt"] is None else max(speech, state["stt"])
        if kind == 1:
            if not state["model_complete"] or (wait and not state["has_text"]):
                return None
            return self.now if (not wait or (state["finalized"] and state["vad_stopped"])) else state["stt"]
        if kind == 2:
            if state["external_speaking"] or (wait and (not state["has_text"] or state["interim"])):
                return None
            return state["external"]
        return None

    def advance(self):
        if not self.active or self.speaking:
            return []
        out = []
        for index, (config, state) in enumerate(zip(self.config, self.entries)):
            deadline = self.ready_at(config, state)
            if deadline is not None and self.now >= deadline:
                state["fired"] = True
                kind, _, _, deferred = config
                reason = 2 if kind == 2 else 1 if kind == 1 and state["vad_stopped"] else 0
                emit = int(state["external_emit"]) if kind == 2 else 1
                out.append((index, deferred, emit, reason))
        return out

    def step(self, values, text=b""):
        request = list(values) + [0] * (8 - len(values))
        op, supplied, speaking, frame, finalized, safety_present, safety, _ = request
        decoded = text if isinstance(text, str) else text.decode("utf-8")
        out = []
        if op in (1, 4, 5, 6):
            self.now = max(self.now, supplied)
        if op == 1:
            self.active, self.speaking = True, bool(speaking)
            self.entries = [self.empty() for _ in self.config]
        elif op in (2, 3):
            self.active, self.speaking = False, False
            self.entries = [self.empty() for _ in self.config]
            if op == 3:
                self.now = 0
        elif op == 8:
            self.stt, self.vad = supplied, speaking
        elif op == 9:
            for entry in self.config:
                if entry[0] != 3:
                    entry[2] = 0
        elif op == 4:
            self.speaking = bool(speaking)
            if self.active:
                name = self.names[frame]
                for index, (config, state) in enumerate(zip(self.config, self.entries)):
                    kind, timeout, wait, deferred = config
                    if name in ("VadUserStartedSpeaking", "VadUserStartedSpeakingDetailed", "UserStartedSpeaking", "ProposedUserStartedSpeaking"):
                        state.update(finalized=False, vad_stopped=False, model_complete=False,
                                     speech=None, stt=None, external=None, fired=False)
                        if kind == 2 and name in ("UserStartedSpeaking", "ProposedUserStartedSpeaking"):
                            state["external_speaking"] = True
                            state["external_emit"] = name == "ProposedUserStartedSpeaking"
                    elif name in ("VadUserStoppedSpeaking", "VadUserStoppedSpeakingDetailed"):
                        state.update(vad_stopped=True, fired=False, stt=safety if safety_present else None,
                                     speech=min(U64_MAX, self.now + timeout) if kind == 0 else None)
                    elif name in ("InterimTranscription", "InterimTranscriptionDetailed"):
                        state.update(finalized=False, interim=True)
                    elif name in ("Transcription", "TranscriptionDetailed"):
                        trimmed = any(ord(c) not in RUST_WHITESPACE for c in decoded)
                        if not trimmed and kind != 2:
                            continue
                        state["has_text"] |= bool(decoded)
                        state["finalized"] |= bool(finalized)
                        state.update(interim=False, fired=False)
                        if kind == 0 and not self.speaking and not state["vad_stopped"]:
                            state.update(speech=min(U64_MAX, self.now + timeout), stt=self.now)
                        elif kind == 1 and not self.speaking and not state["vad_stopped"]:
                            ready = state["model_complete"] and finalized
                            state["model_complete"] = True
                            state["stt"] = self.now if ready else min(U64_MAX, self.now + max(0, self.stt - self.vad))
                        elif kind == 2:
                            state["external"] = min(U64_MAX, self.now + timeout)
                    elif name in ("UserStoppedSpeaking", "ProposedUserStoppedSpeaking"):
                        if kind == 2:
                            state.update(external_speaking=False, external_emit=name == "ProposedUserStoppedSpeaking",
                                         fired=False, external=self.now)
                    elif name == "UserTurnInferenceCompleted" and kind == 3 and not self.speaking:
                        out.append((index, 0, 1, 3))
                out.extend(self.advance())
        elif op == 5:
            out = self.advance()
        elif op == 6:
            if self.active and not self.speaking:
                for config, state in zip(self.config, self.entries):
                    if config[0] == 1:
                        state["model_complete"] = True
            out = self.advance()
        out.sort()
        deadlines = []
        if self.active and not self.speaking:
            deadlines = [d for c, s in zip(self.config, self.entries) if (d := self.ready_at(c, s)) is not None]
        header = (len(out), self.now, int(self.active), int(self.speaking), int(bool(deadlines)),
                  min(deadlines) if deadlines else 0, self.flags, 0)
        return 0, header, out


class TurnStopNativeTests(unittest.TestCase):
    def test_speech_floor_and_stt_safety_are_independent(self):
        t = NativeTurnStop([(0, 100, 1, 0)])
        t.step([1, 0, 1])
        t.process("Transcription", 1, speaking=True, text="one", finalized=False)
        self.assertEqual(t.process("VadUserStoppedSpeaking", 20, safety=500)[1][4:6], (1, 500))
        self.assertEqual(t.step([5, 120])[2], [])
        self.assertEqual(t.process("TranscriptionDetailed", 150, text="final", finalized=True)[2], [(0, 0, 1, 0)])
        self.assertEqual(t.step([5, 500])[2], [])
        t = NativeTurnStop([(0, 100, 0, 0)])
        t.step([1, 0, 1])
        self.assertEqual(t.process("VadUserStoppedSpeaking", 20)[1][4], 0)
        self.assertEqual(t.step([5, 1000])[2], [])
        self.assertEqual(t.process("Transcription", 1001, text="done", finalized=True)[2], [(0, 0, 1, 0)])

    def test_external_start_latches_across_vad_silence_and_adoption_preserves_emit(self):
        for proposed in (False, True):
            t = NativeTurnStop([(2, 100, 1, 1), (3, 0, 0, 0)])
            t.step([1, 0, 1])
            t.process("ProposedUserStartedSpeaking" if proposed else "UserStartedSpeaking", 0, speaking=True)
            t.process("Transcription", 10, speaking=True, text="accepted", finalized=True)
            t.process("VadUserStoppedSpeaking", 20, safety=20)
            self.assertEqual(t.step([5, 110])[2], [])
            stop = t.process("ProposedUserStoppedSpeaking" if proposed else "UserStoppedSpeaking", 120)
            self.assertEqual(stop[2], [(0, 1, int(proposed), 2)])
            self.assertEqual(t.step([5, 200])[2], [])
            self.assertEqual(t.process("UserTurnInferenceCompleted", 220)[2], [(1, 0, 1, 3)])

    def test_external_empty_final_clears_interim_without_fabricating_text(self):
        t = NativeTurnStop([(2, 100, 1, 0), (0, 100, 1, 0)])
        t.step([1])
        t.process("Transcription", 0, text="text", finalized=True)
        t.process("InterimTranscriptionDetailed", 20, text="pending")
        self.assertEqual(t.step([5, 100])[2], [(1, 0, 1, 0)])
        self.assertEqual(t.process("TranscriptionDetailed", 110, text="", finalized=True)[2], [])
        self.assertEqual(t.step([5, 209])[2], [])
        self.assertEqual(t.step([5, 210])[2], [(0, 0, 1, 2)])
        fresh = NativeTurnStop([(2, 100, 1, 0)])
        fresh.step([1])
        fresh.process("Transcription", 0, text="", finalized=True)
        self.assertEqual(fresh.step([5, 1000])[2], [])

    def test_analyzer_model_gate_and_transcript_only_fallback(self):
        t = NativeTurnStop([(1, 0, 1, 0)], stt=500, vad=200)
        t.step([1])
        first = t.process("Transcription", 10, text="prefix", finalized=False)
        self.assertEqual(first[1][4:6], (1, 310))
        self.assertEqual(t.step([5, 309])[2], [])
        self.assertEqual(t.process("TranscriptionDetailed", 310, text="final", finalized=True)[2], [(0, 0, 1, 0)])
        t.step([1, 400, 1])
        t.process("Transcription", 410, speaking=True, text="spoken", finalized=True)
        self.assertEqual(t.step([6, 420])[2], [])
        t.process("VadUserStoppedSpeakingDetailed", 430, safety=700)
        self.assertEqual(t.step([5, 800])[2], [])
        self.assertEqual(t.step([6, 810])[2], [(0, 0, 1, 1)])

    def test_ordered_independent_consumption_and_deferred_detection(self):
        t = NativeTurnStop([(0, 100, 1, 1), (0, 200, 1, 1), (3, 0, 0, 0)])
        t.step([1])
        t.process("Transcription", 0, text="one", finalized=True)
        self.assertEqual(t.step([5, 100])[2], [(0, 1, 1, 0)])
        self.assertEqual(t.step([5, 200])[2], [(1, 1, 1, 0)])
        self.assertEqual(t.step([5, 300])[2], [])
        t.process("Transcription", 350, text="two", finalized=True)
        self.assertEqual(t.step([5, 550])[2], [(0, 1, 1, 0), (1, 1, 1, 0)])
        self.assertEqual(t.process("UserTurnInferenceCompleted", 560)[2], [(2, 0, 1, 3)])
        t.step([2])
        self.assertEqual(t.process("UserTurnInferenceCompleted", 570)[2], [])


    def test_monotonic_clock_reset_and_saturated_deadline_presence(self):
        t = NativeTurnStop([(0, 100, 1, 0)])
        t.step([1, 100])
        t.process("Transcription", 50, text="x", finalized=True)
        self.assertEqual(t.step([7])[1][1:6], (100, 1, 0, 1, 200))
        self.assertEqual(t.step([5, 199])[2], [])
        self.assertEqual(t.step([5, 200])[2], [(0, 0, 1, 0)])
        self.assertEqual(t.step([2])[1][1], 200)
        self.assertEqual(t.step([3])[1][1], 0)
        t.step([1, U64_MAX - 10])
        t.process("Transcription", U64_MAX - 10, text="x", finalized=True)
        self.assertEqual(t.step([7])[1][4:6], (1, U64_MAX))
        self.assertEqual(t.step([5, U64_MAX - 1])[2], [])
        self.assertEqual(t.step([5, U64_MAX])[2], [(0, 0, 1, 0)])

    def test_native_unicode_traits_and_malformed_utf8(self):
        module = load_module("core/turn_stop")
        def traits(data):
            buf = Buffer(data)
            result = module.ts_text_traits(buf.ptr, buf.size)
            self.assertEqual(buf.bytes(), data)
            buf.assert_canaries()
            return result
        self.assertEqual(traits(b""), 0)
        for code in RUST_WHITESPACE:
            self.assertEqual(traits(chr(code).encode()), 1, code)
        for code in (0, 28, 29, 30, 31, 0x180E, 0x200B, 0xFEFF, 0x1F63A, 0x10FFFF):
            self.assertEqual(traits(chr(code).encode()), 3, code)
        whitespace = "".join(map(chr, sorted(RUST_WHITESPACE)))
        self.assertEqual(traits(whitespace.encode()), 1)
        self.assertEqual(traits((whitespace + "文").encode()), 3)
        for data in (b"\xc0\x80", b"\xed\xa0\x80", b"\xf4\x90\x80\x80", b"\xf5\x80\x80\x80",
                     b"\xe0\x80\x80", b"\xf0\x80\x80\x80", b"\xc2", b"\xe2\x80", b"\x80", b"x\xff"):
            self.assertEqual(traits(data), INVALID, data)
        rng = random.Random(0x55544638)
        for _ in range(2000):
            data = bytes(rng.randrange(256) for _ in range(rng.randrange(12)))
            try:
                text = data.decode("utf-8")
            except UnicodeDecodeError:
                expected = INVALID
            else:
                expected = int(bool(text)) | (int(any(ord(c) not in RUST_WHITESPACE for c in text)) << 1)
            self.assertEqual(traits(data), expected, data)

    def test_sixty_four_policies_and_empty_chain(self):
        t = NativeTurnStop([(0, index, 1, int(index % 2)) for index in range(64)])
        t.step([1])
        initial = t.process("Transcription", 100, text="all", finalized=True)
        self.assertEqual(initial[2], [(0, 0, 1, 0)])
        output = t.step([5, 200])
        self.assertEqual(output[2], [(index, int(index % 2), 1, 0) for index in range(1, 64)])
        empty = NativeTurnStop([])
        empty.step([1])
        self.assertEqual(empty.process("UserTurnInferenceCompleted", 100)[2], [])
        self.assertEqual(empty.step([7])[1][4:7], (0, 0, 0))

    def test_rejection_does_not_advance_clock_or_mutate_state(self):
        t = NativeTurnStop([(0, 100, 1, 0)])
        t.step([1, 50])
        before = t.state.bytes()
        for request, text in (([0, 100000], b""), ([10, 100000], b""),
                              ([4, 100000, 2, KIND["Text"]], b""),
                              ([4, 100000, 0, 180], b""),
                              ([4, 100000, 0, KIND["Transcription"], 2], b"x"),
                              ([4, 100000, 0, KIND["Transcription"], 1], b"\xff")):
            self.assertEqual(t.step(request, text)[0], 4)
            self.assertEqual(t.state.bytes(), before)
            self.assertEqual(t.last_response, b"\xCC" * len(t.last_response))
        module = t.module
        for invalid in ((2, 0, 1, 0), (3, 0, 0, 1), (0, 86400000000001, 0, 0), (4, 0, 0, 0)):
            config = Buffer(words([2, 0, 0, 0, 0, 10, 1, 0, *invalid], 12))
            state = Buffer(module.turn_stop_state_bytes(2), fill=0xDA)
            self.assertEqual(module.turn_stop_init(config.ptr, config.size, state.ptr, state.size), 4)
            self.assertEqual(state.bytes(), b"\xDA" * state.size)

    def test_randomized_ordered_policy_traces(self):
        names = ("VadUserStartedSpeaking", "VadUserStartedSpeakingDetailed", "UserStartedSpeaking",
                 "ProposedUserStartedSpeaking", "VadUserStoppedSpeaking", "VadUserStoppedSpeakingDetailed",
                 "InterimTranscription", "InterimTranscriptionDetailed", "Transcription", "TranscriptionDetailed",
                 "UserStoppedSpeaking", "ProposedUserStoppedSpeaking", "UserTurnInferenceCompleted", "Text")
        for seed in (0x570F, 0x7A11, 0xF1A1):
            rng = random.Random(seed)
            strategies = [(0, 50, 1, 1), (1, 0, 1, 0), (2, 80, 1, 1), (3, 0, 0, 0), (0, 150, 0, 0)]
            native, reference = NativeTurnStop(strategies, 170, 40), ReferenceTurnStop(strategies, 170, 40)
            self.assertEqual(native.step([1]), reference.step([1]))
            now = 0
            for tick in range(1500):
                now += rng.randrange(15)
                op = rng.choices((1, 2, 3, 4, 5, 6, 7, 8, 9), (2, 1, 1, 60, 20, 8, 3, 2, 1))[0]
                text = rng.choice(("", " ", "\u2009", "\x1c", "a", "已接受", "🙂"))
                request = [op, max(0, now - rng.randrange(30)), rng.randrange(2), KIND[rng.choice(names)],
                           rng.randrange(2), rng.randrange(2), now + rng.randrange(100)]
                if op == 8:
                    request[1:3] = [rng.randrange(250), rng.randrange(80)]
                with self.subTest(seed=seed, tick=tick):
                    self.assertEqual(native.step(request, text), reference.step(request, text))


class NativeSpeculation:
    """FFI allocation/transport; every transition and decision executes in HIA."""
    def __init__(self):
        self.module = load_module("core/speculation")
        self.state = Buffer(self.module.speculation_state_bytes() + 16, fill=0xA5)
        assert self.module.speculation_init(self.state.ptr, self.state.size) == 0
        assert self.state.bytes()[1664:] == b"\xA5" * 16

    def step(self, values, records=(), *, source_bytes=None, request_bytes=None, response_size=112):
        payload = words(values) if request_bytes is None else request_bytes
        source_raw = words([value for record in records for value in record], len(records) * 3) if source_bytes is None else source_bytes
        request, source = Buffer(payload), Buffer(source_raw)
        response = Buffer(response_size, fill=0xCC)
        result = self.module.speculation_step(request.ptr, request.size, source.ptr, source.size,
                                               self.state.ptr, self.state.size, response.ptr, response.size)
        assert request.bytes() == payload and source.bytes() == source_raw
        for buffer in (request, source, self.state, response):
            buffer.assert_canaries()
        self.last_response = response.bytes()
        if result:
            assert self.last_response == b"\xCC" * response_size
            return result, None
        assert self.last_response[96:] == b"\xCC" * (response_size - 96)
        assert self.state.bytes()[1664:] == b"\xA5" * 16
        return result, struct.unpack("<12Q", self.last_response[:96])

    def bind(self, *, context=123, runtime=10, index=2, epoch=4, health=(1, 0, 0), origins=()):
        return self.step([5, 0, 0, context, runtime, index, int(epoch is not None), epoch or 0,
                          *health, len(origins)], origins)

    def confirm(self, payload=None, *, health=(1, 0, 0), observations=()):
        return self.step([1, int(payload is not None), payload or 0, 0, 0, 0, 0, 0, *health], observations)

    def effect(self, *, health=(1, 0, 0), observations=()):
        return self.step([7, 0, 0, 0, 0, 0, 0, 0, *health], observations)


class ReferenceSpeculation:
    """Object model of speculation.rs; it does not use the HIA buffer layout."""
    def __init__(self):
        self.status = "pending"
        self.claimed = False
        self.context = None
        self.admission = None

    def current(self, health, observed):
        admission = self.admission
        if health != admission["health"]:
            return False
        if admission["epoch"] is None:
            return True
        epochs = [admission["epoch"]] + [entry[2] for entry in admission["origins"]]
        return all(now[2] <= captured for now, captured in zip(observed, epochs))

    def cancel(self):
        changed = self.status != "cancelled"
        self.status = "cancelled"
        self.context = None
        self.admission = None
        return changed

    def step(self, values, records=()):
        request = list(values) + [0] * (12 - len(values))
        op = request[0]
        previous_context, previous_admission = self.context, self.admission
        accepted = notification = False
        if op == 1:
            if self.status == "pending":
                if self.admission is not None and not self.current(tuple(request[8:11]), records):
                    notification = self.cancel()
                else:
                    self.context = request[2] if request[1] else None
                    self.status = "confirmed"
                    accepted = notification = True
        elif op in (2, 9):
            accepted = notification = self.cancel()
        elif op == 3:
            if self.status == "confirmed":
                self.status = "released"
                accepted = notification = True
        elif op == 4:
            if not self.claimed and self.status != "cancelled":
                self.claimed = accepted = True
        elif op == 5:
            if self.claimed and self.admission is None and self.status != "cancelled":
                self.admission = dict(context=request[3], runtime=request[4], index=request[5],
                                      epoch=request[7] if request[6] else None,
                                      health=tuple(request[8:11]), origins=list(records))
                accepted = True
        elif op == 6:
            if self.status == "pending":
                notification = self.cancel()
            elif self.status in ("confirmed", "released"):
                accepted = True
        elif op == 7:
            accepted = (self.status == "released" and self.admission is not None and
                        self.current(tuple(request[8:11]), records) and bool(self.admission["health"][0]))
        elif op == 8:
            accepted = True
        released_admission = previous_admission is not None and self.admission is None
        released_context = previous_context is not None and self.context is None
        response = (int(accepted), {"pending": 0, "confirmed": 1, "released": 2, "cancelled": 3}[self.status],
                    int(self.claimed), int(self.admission is not None),
                    self.admission["context"] if self.admission else 0,
                    int(self.context is not None), self.context if self.context is not None else 0,
                    int(notification), int(released_admission),
                    previous_admission["context"] if released_admission else 0,
                    int(released_context), previous_context if released_context else 0)
        return 0, response


class SpeculationNativeTests(unittest.TestCase):
    def test_single_claim_confirmation_release_and_retained_ownership(self):
        s = NativeSpeculation()
        self.assertEqual(s.step([8]), (0, (1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)))
        self.assertEqual(s.bind()[1][0], 0)
        self.assertEqual(s.step([3])[1][0], 0)
        self.assertEqual(s.step([4])[1][:3], (1, 0, 1))
        self.assertEqual(s.step([4])[1][0], 0)
        self.assertEqual(s.bind()[1][3:5], (1, 123))
        self.assertEqual(s.bind(context=999)[1][0], 0)
        self.assertEqual(s.confirm(44, observations=[(10, 2, 4)])[1][:8], (1, 1, 1, 1, 123, 1, 44, 1))
        self.assertEqual(s.confirm(55)[1][0:8], (0, 1, 1, 1, 123, 1, 44, 0))
        self.assertEqual(s.effect()[1][0], 0)
        self.assertEqual(s.step([6])[1][0], 1)
        self.assertEqual(s.step([3])[1][0:2], (1, 2))
        self.assertEqual(s.effect(observations=[(10, 2, 4)])[1][0], 1)
        self.assertEqual(s.step([2])[1], (1, 3, 1, 0, 0, 0, 0, 1, 1, 123, 1, 44))
        for operation in (1, 2, 3, 4, 5, 6, 7, 9):
            self.assertEqual(s.step([operation])[1][:8], (0, 3, 1, 0, 0, 0, 0, 0))

    def test_confirmation_can_overtake_context_and_binding(self):
        s = NativeSpeculation()
        self.assertEqual(s.confirm(0)[1][5:8], (1, 0, 1))
        self.assertEqual(s.step([3])[1][0:2], (1, 2))
        self.assertEqual(s.effect()[1][0], 0)
        self.assertEqual(s.step([4])[1][0], 1)
        self.assertEqual(s.bind(epoch=None, context=0)[1][3:5], (1, 0))
        self.assertEqual(s.effect()[1][0], 1)
        self.assertEqual(s.step([9])[1][8:12], (1, 0, 1, 0))

    def test_pending_tool_intent_withdraws_prediction_and_drop_is_terminal(self):
        s = NativeSpeculation()
        s.step([4]); s.bind()
        self.assertEqual(s.step([6])[1], (0, 3, 1, 0, 0, 0, 0, 1, 1, 123, 0, 0))
        self.assertEqual(s.confirm(99)[1][0], 0)
        for release in (False, True):
            s = NativeSpeculation(); s.confirm(888)
            if release:
                s.step([3])
            self.assertEqual(s.step([6])[1][0], 1)
            self.assertEqual(s.step([9])[1][10:12], (1, 888))
            self.assertEqual(s.effect()[1][0], 0)

    def test_health_generation_rechecked_at_confirmation_and_every_effect(self):
        captured = (1, 9, 17)
        for current in ((0, 9, 17), (1, 10, 17), (1, 9, 18)):
            s = NativeSpeculation(); s.step([4]); s.bind(health=captured)
            result = s.confirm(77, health=current, observations=[(10, 2, 4)])[1]
            self.assertEqual(result, (0, 3, 1, 0, 0, 0, 0, 1, 1, 123, 0, 0))
            s = NativeSpeculation(); s.step([4]); s.bind(health=captured)
            s.confirm(77, health=captured, observations=[(10, 2, 4)]); s.step([3])
            before = s.state.bytes()
            self.assertEqual(s.effect(health=current, observations=[(10, 2, 4)])[1][0], 0)
            self.assertEqual(s.state.bytes(), before)
            self.assertEqual(s.effect(health=captured, observations=[(10, 2, 4)])[1][0], 1)
        s = NativeSpeculation(); s.step([4]); s.bind(health=(0, 2, 7))
        self.assertEqual(s.confirm(health=(0, 2, 7), observations=[(10, 2, 4)])[1][0], 1)
        s.step([3])
        self.assertEqual(s.effect(health=(0, 2, 7), observations=[(10, 2, 4)])[1][0], 0)
        self.assertEqual(s.effect(health=(1, 2, 7), observations=[(10, 2, 4)])[1][0], 0)

    def test_local_epoch_and_ordered_origins_including_absent_generation(self):
        origins = [(40, 1, 8), (50, 2, 16), (40, 2, 9)]
        current = [(10, 2, 4), *origins]
        for stale_index in range(len(current)):
            s = NativeSpeculation(); s.step([4]); s.bind(origins=origins)
            changed = list(current)
            runtime, node, epoch = changed[stale_index]
            changed[stale_index] = (runtime, node, epoch + 1)
            self.assertEqual(s.confirm(observations=changed)[1][:2], (0, 3))
        s = NativeSpeculation(); s.step([4]); s.bind(origins=origins)
        self.assertEqual(s.confirm(observations=current)[1][0], 1)
        s.step([3])
        self.assertEqual(s.effect(observations=current)[1][0], 1)
        before = s.state.bytes()
        bad = current[:-1] + [(40, 2, 10)]
        self.assertEqual(s.effect(observations=bad)[1][:2], (0, 2))
        self.assertEqual(s.state.bytes(), before)
        # source_is_stale(None) deliberately ignores inherited epochs too.
        s = NativeSpeculation(); s.step([4]); s.bind(epoch=None, origins=origins)
        self.assertEqual(s.confirm(observations=[])[1][0], 1)
        s.step([3])
        self.assertEqual(s.effect(observations=[])[1][0], 1)

    def test_shared_native_handle_preserves_single_inference_claim(self):
        first = NativeSpeculation()
        second = object.__new__(NativeSpeculation)
        second.module, second.state = first.module, first.state
        self.assertEqual(first.step([4])[1][0], 1)
        self.assertEqual(second.step([4])[1][0], 0)
        second.confirm(101)
        self.assertEqual(first.step([8])[1][5:7], (1, 101))
        self.assertEqual(second.step([9])[1][1], 3)
        self.assertEqual(first.confirm(102)[1][0], 0)

    def test_sixty_four_origins_and_full_width_epochs(self):
        origins = [(i + 100, i, U64_MAX - i) for i in range(64)]
        observations = [(U64_MAX, U64_MAX, U64_MAX), *origins]
        s = NativeSpeculation(); s.step([4])
        s.bind(runtime=U64_MAX, index=U64_MAX, epoch=U64_MAX,
               context=U64_MAX, health=(1, U64_MAX, U64_MAX), origins=origins)
        self.assertEqual(s.confirm(U64_MAX, health=(1, U64_MAX, U64_MAX), observations=observations)[1][0], 1)
        s.step([3])
        self.assertEqual(s.effect(health=(1, U64_MAX, U64_MAX), observations=observations)[1][0], 1)
        self.assertEqual(s.step([2])[1][8:12], (1, U64_MAX, 1, U64_MAX))

    def test_bad_requests_observation_identity_and_state_preserve_all_bytes(self):
        s = NativeSpeculation(); s.step([4]); s.bind(origins=[(30, 4, 19)])
        before = s.state.bytes()
        invalid_requests = ([0], [10], [1, 2], [7, 0, 0, 0, 0, 0, 0, 0, 2],
                            [5, 0, 0, 0, 0, 0, 2], [5, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 65])
        for request in invalid_requests:
            self.assertEqual(s.step(request)[0], 4)
            self.assertEqual(s.state.bytes(), before)
        for observations in ([], [(10, 2, 4)], [(11, 2, 4), (30, 4, 19)],
                             [(10, 2, 4), (31, 4, 19)], [(10, 2, 4), (30, 5, 19)]):
            self.assertEqual(s.confirm(health=(1, 0, 0), observations=observations)[0], 4)
            self.assertEqual(s.state.bytes(), before)
        self.assertEqual(s.step([8], response_size=95)[0], 4)
        self.assertEqual(s.step([8], request_bytes=b'\0' * 95)[0], 4)
        for word, value in ((0, 0), (1, 4), (2, 2), (3, 2), (4, 2), (9, 2), (11, 2), (14, 65), (2, 0), (1, 3), (4, 1)):
            damaged = bytearray(before)
            struct.pack_into('<Q', damaged, word * 8, value)
            s.state = Buffer(damaged)
            self.assertEqual(s.step([8])[0], 5)
            self.assertEqual(s.state.bytes(), bytes(damaged))
        s.state = Buffer(before)
        module = s.module
        small = Buffer(1663, fill=0xA5)
        self.assertEqual(module.speculation_init(small.ptr, small.size), 4)
        self.assertEqual(small.bytes(), b'\xA5' * 1663)

    def test_randomized_admission_and_owner_lifetimes(self):
        rng = random.Random(0x53504543)
        total = 0
        for session in range(160):
            native, model = NativeSpeculation(), ReferenceSpeculation()
            health = (rng.randrange(2), rng.getrandbits(8), rng.getrandbits(8))
            for _ in range(50):
                op = rng.choices(range(1, 10), (12, 1, 12, 15, 16, 2, 20, 10, 1))[0]
                if rng.randrange(10) == 0:
                    field = rng.randrange(3)
                    changed = list(health)
                    changed[field] = 1 - changed[field] if field == 0 else changed[field] + 1
                    health = tuple(changed)
                request = [op, rng.randrange(2), rng.getrandbits(64), 0, 0, 0, 0, 0, *health, 0]
                records = []
                if op == 5:
                    origins = [(rng.randrange(20), rng.randrange(4), rng.randrange(50)) for _ in range(rng.randrange(6))]
                    request[3:8] = [rng.getrandbits(64), rng.randrange(20), rng.randrange(4), rng.randrange(2), rng.randrange(50)]
                    request[11] = len(origins)
                    records = origins
                elif model.admission is not None:
                    admission = model.admission
                    records = [(admission['runtime'], admission['index'], admission['epoch'] or 0), *admission['origins']]
                    if records and rng.randrange(4) == 0:
                        at = rng.randrange(len(records))
                        r, n, epoch = records[at]
                        records[at] = (r, n, epoch + 1)
                with self.subTest(session=session, operation=total):
                    self.assertEqual(native.step(request, records), model.step(request, records))
                total += 1
        self.assertEqual(total, 8000)


if __name__ == "__main__":
    unittest.main()
