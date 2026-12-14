"""Direct native membership/owner slice of the composition lifecycle."""
from __future__ import annotations

import random
import struct
import unittest

from native import Buffer, load_module


def words(data):
    return struct.unpack("<" + "Q" * (len(data) // 8), data)


class Membership:
    def __init__(self, module, capacity=8, root=1, processors=3, timeout=100):
        self.module = module
        self.buffer = Buffer(module.lifecycle_state_bytes(capacity))
        self.capacity = capacity
        self.root = root
        self.call("lifecycle_init", capacity, root, processors, timeout, 17)

    def call(self, name, *args, status=0):
        result = getattr(self.module, name)(self.buffer.ptr, self.buffer.size, *args)
        if result != status:
            raise AssertionError((name, result, status, args))
        self.buffer.assert_canaries()
        return result

    def register(self, owner, index, identity, processors=2, timeout=90, status=0):
        return self.call("lifecycle_register", owner, index, identity, processors, timeout, status=status)

    def observe(self, identity, state, cleanup=0, alive=1, status=0):
        return self.call("lifecycle_observe", identity, state, cleanup, alive, status=status)

    def snapshot(self, identity):
        out = Buffer(256, fill=0xA5)
        self.call("lifecycle_snapshot", identity, out.ptr, out.size)
        out.assert_canaries()
        return words(out.bytes())

    def ids(self):
        data = words(self.buffer.bytes())
        return [data[48 + 24 * i] for i in range(data[2])]


class PipelineLifecycleMembershipTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("core/pipeline_lifecycle")

    def test_native_receipt(self):
        claims = self.module.hia_receipt["artifacts"]["shared"]["claims"]
        self.assertTrue(claims["direct_machine_code"])
        for key in ("fallback_used", "c_codegen_used", "rust_codegen_used", "llvm_codegen_used", "assembler_used"):
            self.assertFalse(claims[key])

    def test_initial_state_and_registration(self):
        group = Membership(self.module, 3, root=10)
        root = group.snapshot(10)
        self.assertEqual(root[:8], (3, 0, 1, 0, 1, 10, 1, 17))
        self.assertEqual(root[8:17], (10, 0, 0, 3, 0, 1, 0, 0, 100))
        group.register(10, 2, 11, processors=4, timeout=37)
        child = group.snapshot(11)
        self.assertEqual(child[:7], (3, 1, 1, 0, 2, 11, 1))
        self.assertEqual(child[8:17], (11, 10, 2, 4, 0, 1, 0, 0, 37))
        self.assertEqual(group.ids(), [11])

    def test_private_owner_and_processor_identity(self):
        group = Membership(self.module)
        group.register(1, 1, 2)
        group.register(1, 1, 3)
        group.call("lifecycle_owned_admission", 2, 1, 1)
        group.call("lifecycle_owned_admission", 2, 1, 0, status=2)
        group.call("lifecycle_owned_admission", 2, 3, 1, status=2)
        group.call("lifecycle_owned_admission", 2, 999, 1, status=2)
        group.call("lifecycle_owned_admission", 1, 1, 1, status=2)
        group.register(2, 0, 4)
        group.call("lifecycle_owned_admission", 4, 2, 0)
        group.call("lifecycle_owned_admission", 4, 1, 0, status=2)

    def test_duplicate_recycled_and_invalid_identities_are_atomic(self):
        group = Membership(self.module)
        group.register(1, 0, 2)
        for args in ((1, 0, 2, 2, 9), (1, 0, 0, 2, 9), (1, 3, 3, 2, 9), (1, 0, 3, 0, 9)):
            before = group.buffer.bytes()
            group.call("lifecycle_register", *args, status=4)
            self.assertEqual(group.buffer.bytes(), before)
        group.observe(2, 2, cleanup=1)
        group.register(1, 0, 3)
        self.assertEqual(group.ids(), [3])
        group.register(1, 0, 2, status=4)

    def test_absent_dead_finished_and_sealed_owner(self):
        group = Membership(self.module)
        group.register(999, 0, 2, status=2)
        group.register(1, 0, 2)
        group.observe(2, 1, alive=0)
        group.register(2, 0, 3, status=2)
        group.call("lifecycle_owned_admission", 2, 1, 0, status=2)
        group.register(1, 0, 3)
        group.observe(3, 4)
        group.register(3, 0, 4, status=2)
        group.call("lifecycle_seal_membership")
        group.register(1, 0, 4, status=2)
        group.call("lifecycle_owned_admission", 3, 1, 0, status=2)
        group.call("lifecycle_seal_membership")
        self.assertEqual(group.snapshot(1)[3], 1)

    def test_pruning_is_stable_and_finished_without_cleanup_is_retained(self):
        group = Membership(self.module, capacity=6)
        for identity in range(2, 7):
            group.register(1, 0, identity)
        group.observe(2, 2)
        group.observe(3, 3, cleanup=1)
        group.observe(4, 1, alive=0)
        group.observe(6, 5, cleanup=1)
        group.register(1, 0, 7)
        self.assertEqual(group.ids(), [2, 5, 7])
        self.assertEqual(group.snapshot(2)[12], 2)
        self.assertEqual(group.snapshot(3)[6], 0)
        self.assertEqual(group.snapshot(4)[6], 0)

    def test_small_capacity_and_reuse_after_cleanup(self):
        group = Membership(self.module, capacity=1)
        group.register(1, 0, 2)
        group.register(1, 0, 3, status=1)
        group.observe(2, 2)
        group.register(1, 0, 3, status=1)
        group.observe(2, 2, cleanup=1)
        group.register(1, 0, 3)
        self.assertEqual(group.ids(), [3])
        self.assertEqual(group.snapshot(3)[4], 2)
        Membership(self.module, capacity=0).register(1, 0, 2, status=1)

    def test_exact_4096_composition_bound_and_pruned_root(self):
        group = Membership(self.module, capacity=4096)
        for identity in range(2, 4097):
            group.register(1, 0, identity)
        self.assertEqual(group.snapshot(1)[4], 4096)
        group.register(1, 0, 4097, status=1)
        group.observe(1, 4, cleanup=1)
        # A still-running direct owner can register before its supervisor sees
        # the finished ancestor; admission checks its direct owner, not root.
        group.register(2, 0, 4097)
        self.assertEqual(group.snapshot(2)[1:5], (4096, 0, 0, 4096))
        group.register(2, 0, 4098, status=1)

    def test_cleanup_and_liveness_facts_are_monotonic(self):
        group = Membership(self.module)
        group.register(1, 0, 2)
        group.observe(2, 1)
        for state, cleanup, alive in ((0, 0, 1), (1, 1, 1), (6, 0, 1), (1, 2, 1), (1, 0, 2)):
            before = group.buffer.bytes()
            group.observe(2, state, cleanup, alive, status=4)
            self.assertEqual(group.buffer.bytes(), before)
        group.observe(2, 2, cleanup=1)
        group.observe(2, 5, cleanup=1)
        self.assertEqual(group.snapshot(2)[12], 5)
        group.observe(2, 2, cleanup=1, status=4)
        group.observe(2, 5, cleanup=0, status=4)
        group.observe(2, 5, cleanup=1, alive=0)
        group.observe(2, 5, cleanup=1, alive=1, status=4)

    def test_unknown_snapshot_and_short_output(self):
        group = Membership(self.module)
        snapshot = group.snapshot(999)
        self.assertEqual(snapshot[6], 0)
        self.assertEqual(snapshot[8:], (0,) * 24)
        out = Buffer(255, fill=0xAB)
        before = group.buffer.bytes()
        group.call("lifecycle_snapshot", 1, out.ptr, out.size, status=4)
        self.assertEqual(out.bytes(), bytes([0xAB]) * 255)
        self.assertEqual(group.buffer.bytes(), before)
        out.assert_canaries()

    def test_initialization_bounds_and_short_state_are_atomic(self):
        size = self.module.lifecycle_state_bytes(1)
        for capacity, root, processors, extent in ((4097, 1, 1, size), (1, 0, 1, size), (1, 1, 0, size), (1, 1, 1, size - 1)):
            out = Buffer(extent, fill=0xCC)
            status = self.module.lifecycle_init(out.ptr, out.size, capacity, root, processors, 0, 0)
            self.assertEqual(status, 4)
            self.assertEqual(out.bytes(), bytes([0xCC]) * extent)
            out.assert_canaries()
        self.assertEqual(self.module.lifecycle_state_bytes(4097), 0)

    def test_malformed_private_header_is_rejected_without_mutation(self):
        for at, value in ((0, 0), (1, 4097), (2, 9), (3, 2), (4, 2)):
            group = Membership(self.module, capacity=2)
            data = bytearray(group.buffer.bytes())
            struct.pack_into("<Q", data, at * 8, value)
            group.buffer = Buffer(data)
            before = group.buffer.bytes()
            group.register(1, 0, 2, status=5)
            self.assertEqual(group.buffer.bytes(), before)

    def test_random_independent_ordered_membership_model(self):
        rng = random.Random(0xC011EC7)
        group = Membership(self.module, capacity=7)
        model = {}
        order = []
        identity = 2
        for _ in range(1500):
            if order and rng.randrange(3):
                chosen = rng.choice(order)
                item = model[chosen]
                if item["alive"] and not item["cleanup"]:
                    finished = rng.choice((1, 2, 3, 4, 5))
                    if item["state"] >= 2:
                        finished = rng.choice((item["state"], 5))
                    cleanup = int(finished >= 2 and rng.randrange(2) == 0)
                    alive = int(rng.randrange(5) != 0)
                    group.observe(chosen, finished, cleanup, alive)
                    item.update(state=finished, cleanup=cleanup, alive=alive)
            else:
                order = [key for key in order if model[key]["alive"] and not model[key]["cleanup"]]
                status = 0 if len(order) < 7 else 1
                group.register(1, 1, identity, status=status)
                if status == 0:
                    model[identity] = dict(state=0, cleanup=0, alive=1)
                    order.append(identity)
                    identity += 1
            self.assertEqual(group.ids(), order)
            selected = group.snapshot(1)
            self.assertEqual(selected[1], len(order))
            self.assertEqual(selected[4], len(order) + 1)


if __name__ == "__main__":
    unittest.main()
