"""Direct native lifecycle publication/cleanup owner."""
from collections import defaultdict, deque
import random
import struct
import unittest
from native import Buffer, load_module

def unpack(data):
    return struct.unpack("<" + "Q" * (len(data) // 8), data)

class Owner:
    def __init__(self, module, capacity=5, timeout=100, now=0):
        self.module, self.capacity, self.now = module, capacity, now
        self.state = Buffer(module.lifecycle_state_bytes(capacity))
        self.output_size = module.lifecycle_commit_output_bytes(capacity)
        assert module.lifecycle_commit_init(self.state.ptr, self.state.size, capacity, 1, 2, timeout, now) == 0

    def step(self, op, identity=1, *args, now=None, status=0):
        time = self.now if now is None else now
        request = Buffer(struct.pack("<16Q", op, identity, time, *args, *([0] * (13 - len(args)))))
        out = Buffer(self.output_size, fill=0xAA)
        before = self.state.bytes()
        result = self.module.lifecycle_commit_step(self.state.ptr, self.state.size, request.ptr, request.size, out.ptr, out.size)
        assert result == status, (op, identity, args, result, status)
        self.state.assert_canaries(); request.assert_canaries(); out.assert_canaries()
        if result in (3, 4, 5, 7):
            assert self.state.bytes() == before
            assert out.bytes() == bytes([0xAA]) * out.size
            return None, []
        if op != 15:
            self.now = time
        data = unpack(out.bytes())
        assert data[0] <= 2 * self.capacity + 12
        return data[:40], [data[40 + i*5:45 + i*5] for i in range(data[0])]

    def snapshot(self, identity=1):
        return self.step(15, identity)[0]

    def register(self, identity, owner=1, index=0, timeout=100, status=0):
        return self.step(1, owner, identity, index, 2, timeout, status=status)

    def stage(self, identity=1, kind=8, handle=None, **kwargs):
        return self.step(4, identity, kind, identity*100 if handle is None else handle, **kwargs)

    def ack(self, publication, outcome=0, **kwargs):
        return self.step(12, publication[1], publication[2], outcome, **kwargs)

    @staticmethod
    def publications(effects):
        return [e for e in effects if e[0] == 8]

class OutputCarrier:
    """Test-only real bounded queues; separate from native owner metadata."""
    def __init__(self):
        self.capacity = defaultdict(lambda: 16)
        self.closed, self.tokens = set(), set()
        self.queues, self.attempts = defaultdict(deque), []

    def try_send(self, effect):
        _, identity, token, handle, target = effect
        assert token not in self.tokens
        self.tokens.add(token)
        self.attempts.append((identity, handle, target))
        if identity in self.closed:
            return 2
        if len(self.queues[identity]) >= self.capacity[identity]:
            return 1
        self.queues[identity].append(handle)
        return 0

    def settle(self, owner, effects):
        history, pending = list(effects), Owner.publications(effects)
        while pending:
            assert len(pending) == 1
            request = pending[0]
            _, effects = owner.ack(request, self.try_send(request))
            history.extend(effects)
            pending = Owner.publications(effects)
        return history

class LifecycleCommitTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("core/lifecycle_commit")

    def test_root_request_is_not_actual_publication(self):
        o = Owner(self.module, capacity=0)
        o.stage()
        h, effects = o.step(10)
        request = Owner.publications(effects)[0]
        self.assertEqual(request, (8, 1, 1, 100, 2))
        self.assertEqual((h[6], h[11], h[23], h[25]), (0, 0, 0, 1))
        o.step(10, status=3)
        o.step(12, 1, 2, 0, status=7)
        carrier = OutputCarrier()
        history = carrier.settle(o, effects)
        h = o.snapshot()
        self.assertEqual((h[6], h[23], h[32], h[29]), (2, 1, 0, 3))
        self.assertEqual(list(carrier.queues[1]), [100])
        self.assertEqual([e[0] for e in history[-3:]], [4, 2, 3])
        self.assertEqual(o.step(10)[1], [])
        o.step(12, 1, 1, 0, status=7)

    def test_reverse_descendant_order_and_cleanup_barrier(self):
        o = Owner(self.module)
        o.register(2); o.register(3, owner=2); o.register(4)
        for identity in (1, 2, 3, 4):
            o.stage(identity, kind=9 if identity == 3 else 120)
        _, effects = o.step(10)
        self.assertEqual([e[1] for e in effects if e[0] == 5], [1, 2, 3, 4])
        self.assertEqual([e[1] for e in effects if e[0] == 6], [2, 3, 4])
        carrier = OutputCarrier()
        carrier.settle(o, effects)
        self.assertEqual([a[0] for a in carrier.attempts], [4, 3, 2])
        self.assertEqual(o.snapshot(3)[6], 3)
        self.assertEqual((o.snapshot()[6], o.snapshot()[35]), (0, 3))
        o.step(6, 2); o.step(6, 4)
        self.assertEqual(o.step(10)[1], [])
        o.step(6, 3)
        released = carrier.settle(o, o.step(10)[1])
        self.assertEqual([e[1] for e in released if e[0] == 7], [2, 3, 4])
        self.assertEqual((o.snapshot()[6], o.snapshot()[35]), (2, 0))
        self.assertEqual([a[0] for a in carrier.attempts], [4, 3, 2, 1])

    def test_first_stage_and_close_time_win(self):
        o = Owner(self.module)
        o.step(3, now=5)
        o.stage(kind=9, handle=901, now=10)
        h, effects = o.stage(kind=8, handle=902, now=20)
        self.assertEqual((h[9], h[12], h[13]), (5, 901, 3))
        self.assertIn((9, 1, 902, 0, 0), effects)
        carrier = OutputCarrier()
        carrier.settle(o, o.step(10)[1])
        self.assertEqual(list(carrier.queues[1]), [901])
        self.assertEqual(o.snapshot()[6], 3)

    def test_all_drain_facts_gate_every_unfinished_member(self):
        for identity in (1, 2):
            for facts in ((1, 1, 1), (0, 0, 1), (0, 1, 0)):
                o = Owner(self.module)
                o.register(2); o.stage(); o.stage(2)
                o.step(5, identity, *facts)
                h, effects = o.step(10)
                self.assertEqual((h[26], effects), (0, []))
                o.step(5, identity, 0, 1, 1)
                self.assertTrue(Owner.publications(o.step(10)[1]))

    def test_unstaged_member_blocks_finished_member_waits_only_for_cleanup(self):
        o = Owner(self.module)
        o.register(2); o.stage()
        self.assertEqual(o.step(10)[1], [])
        o.step(8, 2); o.step(5, 2, 1, 0, 0)
        h, effects = o.step(10)
        self.assertEqual((h[26], h[35]), (1, 1))
        self.assertEqual(Owner.publications(effects), [])
        o.step(6, 2)
        self.assertEqual(Owner.publications(o.step(10)[1])[0][1], 1)

    def test_first_group_and_local_errors_and_root_precedence(self):
        o = Owner(self.module)
        o.register(2); o.register(3); o.stage()
        o.step(9, 2, 71); o.step(9, 2, 72); o.step(9, 3, 73)
        self.assertEqual((o.snapshot(2)[15], o.snapshot(3)[15]), (71, 73))
        h, effects = o.step(10)
        self.assertEqual((h[6], h[15], h[28], h[26]), (5, 71, 71, 0))
        self.assertEqual(Owner.publications(effects), [])


    def test_descendant_failure_continues_reverse_loop_and_retains_until_root_drop(self):
        o = Owner(self.module)
        for identity in (2, 3, 4):
            o.register(identity)
        for identity in (1, 2, 3, 4):
            o.stage(identity)
        carrier = OutputCarrier()
        carrier.capacity[4] = 0
        carrier.settle(o, o.step(10)[1])
        self.assertEqual([a[0] for a in carrier.attempts], [4, 3, 2])
        self.assertEqual((o.snapshot(4)[6], o.snapshot(4)[15]), (5, 2))
        h, effects = o.step(10)
        self.assertEqual((h[6], h[28], h[35]), (5, 2, 3))
        self.assertEqual(Owner.publications(effects), [])
        o.step(7, 2, status=3)
        self.assertEqual([e[1] for e in o.step(7)[1] if e[0] == 7], [2, 3, 4])

    def test_closed_output_consumes_staged_terminal_once(self):
        o = Owner(self.module)
        o.stage()
        carrier = OutputCarrier()
        carrier.closed.add(1)
        carrier.settle(o, o.step(10)[1])
        h = o.snapshot()
        self.assertEqual((h[6], h[11], h[15], h[23], h[25]), (5, 0, 3, 0, 1))
        self.assertEqual(o.step(10)[1], [])
        self.assertEqual(carrier.attempts, [(1, 100, 2)])

    def test_cleanup_failure_after_publication_blocks_root(self):
        o = Owner(self.module)
        o.register(2); o.stage(); o.stage(2)
        OutputCarrier().settle(o, o.step(10)[1])
        self.assertEqual(o.snapshot(2)[6], 2)
        o.step(9, 2, 91); o.step(6, 2)
        self.assertEqual((o.snapshot(2)[6], o.snapshot(2)[23]), (5, 1))
        h, effects = o.step(10)
        self.assertEqual((h[6], h[15], h[35]), (5, 91, 1))
        self.assertEqual(Owner.publications(effects), [])

    def test_unfinished_output_guard_completion_fails_runtime(self):
        o = Owner(self.module)
        o.register(2)
        h, _ = o.step(6, 2)
        self.assertEqual((h[6], h[15], h[16]), (5, 4, 1))
        self.assertEqual(o.step(10)[0][15], 4)

    def test_pending_and_sealed_roots_keep_deadline(self):
        o = Owner(self.module, timeout=10)
        o.step(3, now=100); o.step(11, now=109)
        self.assertEqual(o.snapshot()[6], 0)
        self.assertEqual(o.step(11, now=110)[0][15], 1)
        o = Owner(self.module, timeout=10)
        o.register(2, timeout=20); o.stage(now=100); o.stage(2)
        OutputCarrier().settle(o, o.step(10)[1])
        h, _ = o.step(11, now=110)
        self.assertEqual((h[6], h[15], h[26], h[35]), (5, 1, 1, 1))

    def test_completed_end_stop_cancel_win_late_tick(self):
        for target, kind in ((2, 8), (3, 9), (4, None)):
            o = Owner(self.module, timeout=0)
            if kind is None:
                o.step(3); o.step(8)
            else:
                o.stage(kind=kind)
                OutputCarrier().settle(o, o.step(10)[1])
            h, effects = o.step(11, now=(1 << 64)-1)
            self.assertEqual((h[6], h[14], h[27], effects), (target, 0, 0, []))

    def test_deadline_local_error_and_first_group_error_are_distinct(self):
        o = Owner(self.module, timeout=5)
        o.register(2); o.stage(); o.step(9, 2, 99)
        h, _ = o.step(11, now=5)
        self.assertEqual((h[15], h[28]), (1, 99))
        self.assertEqual(o.step(10)[0][15], 1)

    def test_zero_timeout_and_u64_clock_boundary(self):
        o = Owner(self.module, timeout=0)
        o.stage(now=30)
        self.assertEqual(o.step(11)[0][15], 1)
        maximum = (1 << 64)-1
        o = Owner(self.module, timeout=3, now=maximum-3)
        o.stage()
        self.assertEqual(o.step(11, now=maximum-1)[0][6], 0)
        self.assertEqual(o.step(11, now=maximum)[0][15], 1)

    def test_owner_loss_cancels_children_even_if_already_finished(self):
        o = Owner(self.module)
        o.register(2); o.register(3, owner=2)
        o.step(8, 2); o.step(8)
        h, effects = o.step(10, 2)
        self.assertEqual(h[6], 4)
        self.assertEqual([e[0] for e in effects], [4, 2, 3])
        self.assertEqual(o.step(10, 3)[0][6], 4)
        o = Owner(self.module)
        o.register(2); o.step(7)
        self.assertEqual(o.step(10, 2)[0][6], 4)

    def test_wait_staged_failure_before_ready_and_ready_before_closed(self):
        o = Owner(self.module)
        self.assertEqual(o.step(14)[0][39], 0)
        o.stage()
        self.assertEqual(o.step(14)[0][39], 1)
        o.step(8)
        self.assertEqual(o.step(14)[0][39], 1)
        o.step(9, 1, 65)
        self.assertEqual(o.step(14)[0][39], 3)
        o = Owner(self.module)
        o.step(8)
        self.assertEqual(o.step(14)[0][39], 2)

    def test_owned_admission_stays_open_while_staged_until_seal(self):
        o = Owner(self.module)
        o.register(2, index=1); o.stage(2)
        self.assertEqual(o.step(13, 2, 1, 1)[0][39], 1)
        self.assertEqual(o.step(13, 2, 1, 0)[0][39], 0)
        o.stage()
        OutputCarrier().settle(o, o.step(10)[1])
        self.assertEqual(o.step(13, 2, 1, 1)[0][39], 0)
        o.register(3, status=2)

    def test_pending_publication_holds_admission_transaction(self):
        o = Owner(self.module)
        o.stage()
        publication = Owner.publications(o.step(10)[1])[0]
        for op, args in ((2,()),(3,()),(4,(8,201)),(5,(0,1,1)),(6,()),(7,()),(8,()),(9,(11,)),(10,()),(11,()),(13,(1,0)),(14,())):
            o.step(op, 1, *args, now=1000, status=3)
        o.step(12, 999, publication[2], 0, status=7)
        self.assertEqual(o.snapshot()[34], publication[2])
        o.ack(publication)

    def test_short_output_is_never_a_publication_ack(self):
        o = Owner(self.module)
        o.stage()
        publication = Owner.publications(o.step(10)[1])[0]
        carrier = OutputCarrier()
        self.assertEqual(carrier.try_send(publication), 0)
        request = Buffer(struct.pack("<16Q", 12, 1, 0, publication[2], 0, *([0]*11)))
        out = Buffer(o.output_size-1, fill=0x5A)
        before = o.state.bytes()
        result = self.module.lifecycle_commit_step(o.state.ptr,o.state.size,request.ptr,request.size,out.ptr,out.size)
        self.assertEqual(result, 4)
        self.assertEqual(o.state.bytes(), before)
        self.assertEqual(out.bytes(), bytes([0x5A])*out.size)
        h, _ = o.ack(publication)  # Retry ACK, never repeat the actual try_send.
        self.assertEqual((h[6],h[23]), (2,1))
        self.assertEqual(len(carrier.attempts), 1)
        out.assert_canaries()

    def test_bad_requests_are_atomic(self):
        o = Owner(self.module, now=10)
        for op,args in ((0,()),(16,()),(4,(10,1)),(4,(8,0)),(5,(2,1,1)),(9,(0,)),(12,(1,3)),(1,(1,0,1,100))):
            o.step(op,1,*args,status=4)
        o.step(3,now=9,status=4)
        o.step(12,1,1,0,status=7)
        o.step(4,999,8,1,status=2)

    def test_root_rechecks_own_drain_while_waiting_for_cleanup(self):
        o = Owner(self.module)
        o.register(2);o.stage();o.stage(2)
        OutputCarrier().settle(o,o.step(10)[1])
        o.step(6,2);o.step(5,1,0,0,1)
        self.assertEqual(o.step(10)[1],[])
        o.step(5,1,0,1,1)
        self.assertEqual(Owner.publications(o.step(10)[1])[0][1],1)

    def test_token_budget_refuses_seal_before_wrap(self):
        o=Owner(self.module)
        o.register(2);o.stage();o.stage(2)
        data=bytearray(o.state.bytes())
        struct.pack_into("<Q",data,11*8,(1<<64)-2)
        o.state=Buffer(data)
        h,effects=o.step(10,status=8)
        self.assertEqual((h[26],h[29],h[32],effects),(0,0,0,[]))

    def test_private_profile_and_extent_validation(self):
        o=Owner(self.module)
        self.assertEqual(self.module.lifecycle_commit_output_bytes(4097),0)
        membership=load_module('core/pipeline_lifecycle')
        self.assertEqual(membership.lifecycle_init(o.state.ptr,o.state.size,5,1,2,100,0),0)
        o.step(15,status=5)


class Member:
    def __init__(self, identity, owner=0, timeout=100):
        self.identity, self.owner, self.timeout = identity, owner, timeout
        self.state, self.accepting, self.ending = 0, True, None
        self.staged, self.frame, self.target = False, 0, 0
        self.failure, self.cleanup = None, False
        self.policy, self.idle, self.controls = False, True, True
        self.alive, self.nodes_closed, self.queues_closed = True, False, False
        self.published, self.retained, self.attempted = False, False, False

    def drained(self):
        return not self.policy and self.idle and self.controls

    def record(self):
        return (self.identity,self.owner,0,2,self.state,int(self.accepting),
                int(self.ending is not None),self.ending or 0,self.timeout,
                int(self.staged),self.frame,self.target,int(self.failure is not None),
                self.failure or 0,int(self.cleanup),int(self.policy),int(self.idle),
                int(self.controls),int(self.alive),int(self.nodes_closed),
                int(self.queues_closed),int(self.published),int(self.retained),
                int(self.attempted))


class CompositionModel:
    """Independent object graph with an explicit reverse publication worklist."""
    def __init__(self, timeout):
        self.members = {1: Member(1, timeout=timeout)}
        self.sealed, self.failure, self.phase, self.now = False, None, 0, 0
        self.retained, self.work = [], deque()
        self.pending, self.next_token, self.issued = None, 1, []

    def add(self, identity, owner, timeout):
        self.members[identity] = Member(identity, owner, timeout)

    def finish(self, member, state):
        if member.state < 2:
            member.state = state
        member.accepting, member.queues_closed = False, True

    def fail(self, member, error):
        if self.failure is None:
            self.failure = error
        if member.failure is None:
            member.failure = error
        member.state = 5
        self.finish(member, 5)

    def close(self, member):
        member.accepting = False
        if member.ending is None:
            member.ending = self.now

    def release(self):
        for identity in self.retained:
            self.members[identity].retained = False
        self.retained = []

    def request(self, member):
        self.pending = (member.identity,self.next_token,member.frame,member.target)
        self.next_token += 1
        member.staged, member.attempted = False, True
        self.issued.append((8,*self.pending))

    def root_if_clean(self):
        root = self.members[1]
        if any(not self.members[i].cleanup for i in self.retained) or not root.drained():
            return
        if self.failure is not None:
            self.fail(root,self.failure)
            self.release()
            self.phase = 3
        elif root.staged:
            self.request(root)
        else:
            self.release()
            self.phase = 3

    def next_descendant(self):
        if self.work:
            self.request(self.members[self.work.popleft()])
        else:
            self.phase = 2
            self.root_if_clean()

    def advance(self, member):
        if member.identity != 1:
            parent = self.members[member.owner]
            if not parent.alive or parent.state >= 2:
                self.finish(member,4)
            return
        if member.state >= 2:
            return
        if self.failure is not None:
            self.fail(member,self.failure)
            return
        if self.phase == 2:
            self.root_if_clean()
            return
        live = [m for m in self.members.values() if m.alive]
        if any(m.state < 2 and (not m.staged or not m.drained()) for m in live):
            return
        self.sealed, self.phase = True, 1
        for m in live:
            m.nodes_closed = True
        self.retained = [m.identity for m in live if m.identity != 1]
        for identity in self.retained:
            self.members[identity].retained = True
        self.work = deque(m.identity for m in reversed(live) if m.identity != 1 and m.state < 2)
        self.next_descendant()

    def event(self, op, identity, now, args):
        self.issued = []
        member = self.members[identity]
        if op == 7 and member.retained:
            return 3
        self.now = now
        if not member.alive:
            return 2
        if op in (2,3,4) and member.state >= 2:
            return 2
        if op == 2:
            member.state = 1
        elif op == 3:
            self.close(member)
        elif op == 4:
            self.close(member)
            if not member.staged:
                member.staged,member.frame,member.target = True,args[1],3 if args[0] == 9 else 2
        elif op == 5:
            member.policy,member.idle,member.controls = map(bool,args)
        elif op == 6:
            if member.state < 2:
                self.fail(member,4)
            member.cleanup = True
        elif op == 7:
            if identity == 1:
                self.release()
            member.alive = False
        elif op == 8:
            self.finish(member,4)
        elif op == 9:
            self.fail(member,args[0])
        elif op == 10:
            self.advance(member)
        elif op == 11:
            if member.state < 2 and member.ending is not None and now-member.ending >= member.timeout:
                self.fail(member,1)
        elif op == 12:
            _,token,_,target = self.pending
            assert token == args[0]
            self.pending = None
            if args[1] == 0:
                member.published = True
                self.finish(member,target)
            else:
                self.fail(member,2 if args[1] == 1 else 3)
            if identity == 1:
                self.release()
                self.phase = 3
            else:
                self.next_descendant()
        return 0


class LifecycleCommitModelTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("core/lifecycle_commit")

    def test_independent_object_model_transitions(self):
        rng = random.Random(0xC011EC71)
        transitions = 0
        publications = 0
        for trial in range(128):
            timeout = rng.randrange(4,61)
            native, model = Owner(self.module,timeout=timeout), CompositionModel(timeout)
            for identity in range(2,rng.randrange(2,7)):
                parent = rng.randrange(1,identity)
                native.register(identity,owner=parent,timeout=timeout+5)
                model.add(identity,parent,timeout+5)
            identities = list(model.members)
            script = []
            if trial % 2 == 0:
                for identity in identities:
                    script.append((4,identity,(rng.choice((8,9,120)),identity*100)))
                script.append((10,1,()))
            for turn in range(48):
                if model.pending is not None:
                    identity, token, _, _ = model.pending
                    op, args = 12, (token,rng.choice((0,0,0,0,1,2)))
                elif script:
                    op,identity,args = script.pop(0)
                else:
                    identity = rng.choice(identities)
                    op = rng.choice((2,3,4,4,5,6,7,8,9,10,10,10,11))
                    args = ()
                    if op == 4:
                        args = (rng.choice((8,9,120)),1000+turn)
                    elif op == 5:
                        args = (rng.randrange(2),rng.randrange(2),rng.randrange(2))
                    elif op == 9:
                        args = (rng.randrange(20,100),)
                now = model.now+rng.randrange(4)
                status = model.event(op,identity,now,args)
                _, effects = native.step(op,identity,*args,now=now,status=status)
                self.assertEqual(Owner.publications(effects),model.issued,(trial,turn,op,identity))
                publications += len(model.issued)
                for key, member in model.members.items():
                    h = native.snapshot(key)
                    self.assertEqual(h[2:26],member.record(),(trial,turn,op,identity,key))
                    self.assertEqual((h[26],h[27],h[28],h[29],h[30],h[35],h[36]),
                                     (int(model.sealed),int(model.failure is not None),
                                      model.failure or 0,model.phase,model.now,len(model.retained),model.next_token))
                    if model.pending:
                        target,token,_,_ = model.pending
                        self.assertEqual(h[32:35],(2 if target == 1 else 1,target,token))
                    else:
                        self.assertEqual(h[32:35],(0,0,0))
                transitions += 1
        self.assertEqual(transitions,6144)
        self.assertGreater(publications,100)


if __name__ == "__main__":
    unittest.main()
