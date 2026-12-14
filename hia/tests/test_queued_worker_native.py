"""Native queued byte worker ownership and standalone syscall carrier controls."""
from __future__ import annotations
import ctypes as C
import errno
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import random
import signal
import socket
import struct
import tempfile
import unittest
from native import Buffer,HIA_ROOT,load_module

INVALID=0x80000001
CAPACITY=0x80000002
MASK=(1<<64)-1

def words(value):
    data=value.bytes() if isinstance(value,Buffer) else value
    return struct.unpack("<"+"Q"*(len(data)//8),data)

def flat(values):
    return [v for b in values for v in (b.ptr,b.size)]

class Worker:
    def __init__(self,module,timeout=10_000_000_000):
        self.module=module
        self.worker,self.ids=Buffer(512),Buffer(16)
        self.composition=Buffer(module.pc_queued_worker_composition_bytes())
        self.storage=Buffer(module.pc_queued_worker_storage_bytes(),fill=0xCD)
        self.request,self.report=Buffer(4160,fill=0xA5),Buffer(512,fill=0xBB)
        config=Buffer(struct.pack("<Q",timeout))
        assert module.pc_queued_worker_init(*flat([config,self.worker,self.ids,self.composition,self.storage,self.request]))==0
        self.check()

    @property
    def state(self):return words(self.worker)
    @property
    def ask(self):return words(self.request)[:8]
    @property
    def pending(self):return self.request.bytes()[64:64+self.ask[4]]

    def check(self):
        for b in [self.worker,self.ids,self.composition,self.storage,self.request,self.report]:b.assert_canaries()

    def snapshot(self):
        return tuple(b.bytes() for b in [self.worker,self.ids,self.composition,self.storage,self.request,self.report])

    def step(self,actual=0,*,now=0,ready=0,source=b"",op=None,sequence=None,reserved=(0,0,0),expected=0):
        ask=self.ask
        result=Buffer(struct.pack("<8Q",ask[0] if op is None else op,
                    ask[1] if sequence is None else sequence,actual&MASK,now,ready,*reserved))
        incoming=Buffer(source)
        before=self.snapshot()
        status=self.module.pc_queued_worker_step(*flat([self.worker,self.ids,self.composition,self.storage,result,incoming,self.request,self.report]))
        self.check();result.assert_canaries();incoming.assert_canaries()
        assert status==expected,(hex(status),hex(expected),ask,list(enumerate(self.state)))
        if expected:assert self.snapshot()==before,"rejected result mutated ownership"
        return self.ask

    def clock(self,now=None):
        assert self.ask[0]==1,self.ask
        self.step(now=self.state[8]+1 if now is None else now)

    def poll(self,ready,*,advance=True):
        assert self.ask[0]==4,self.ask
        self.step((ready&7).bit_count() or 1,ready=ready)
        if advance and self.ask[0]==1:self.clock()

    def read(self,body):
        if self.ask[0]==1:self.clock()
        assert self.ask[0]==4,self.ask
        self.poll(1)
        assert self.ask[0]==2,self.ask
        self.step(len(body),source=body)
        if body:
            self.clock()
            assert self.ask[0]==3,self.ask
            assert self.pending==body

    def close_all(self):
        channels=[]
        while self.ask[0]==6:
            assert self.state[38]==0,"root cleanup preceded its OS close settlements"
            channel=self.ask[2]
            assert channel not in channels
            channels.append(channel);self.step()
        assert self.ask[0]==7,self.ask
        return words(self.report),channels

    def eof(self):
        self.read(b"")
        return self.close_all()

    def cancel(self):
        if self.ask[0]==3:self.step(-errno.EAGAIN)
        if self.ask[0]==1:self.clock()
        self.poll(4)
        assert self.ask[0]==5,self.ask
        self.step(1);self.clock()
        return self.close_all()

    def payload_view(self,handle):
        state=words(self.composition)
        arena_at=(32+4*4+2+self.module.lifecycle_state_bytes(1)//8+
                  self.module.composition_arena_bytes(1,2)//8+1028+2)
        for i in range(4):
            ledger=state[32+4*i:36+4*i]
            slot=state[arena_at+16+16*i:arena_at+32+16*i]
            if slot[0]==handle:return ledger,slot
        return None

class QueuedWorkerNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):cls.module=load_module("runtime/queued_worker")

    def test_native_queue_to_lease_and_graceful_cleanup_order(self):
        w=Worker(self.module)
        w.read(b"queue body")
        handle,lease,attempt=w.state[13:16]
        self.assertTrue(handle and lease and attempt)
        ledger,slot=w.payload_view(handle)
        self.assertEqual(ledger[1:],(0,0,0))
        self.assertEqual(slot[5:7],(0,1))
        self.assertEqual(w.storage.bytes()[slot[7]:slot[7]+slot[4]],b"queue body")
        w.step(10)
        self.assertIsNone(w.payload_view(handle))
        self.assertEqual(w.storage.bytes(),bytes(16384))
        report,channels=w.eof()
        self.assertEqual(channels,[0,1,2])
        self.assertEqual(report[10],1)
        self.assertEqual(report[19:22],(10,10,0))
        self.assertEqual(report[29:32],(1,1,1))
        self.assertEqual(report[34:39],(2,2,2,1,1))
        self.assertTrue(0<report[42]<report[43]<report[44]<report[45])
        self.assertEqual(report[46:49],(1,1,3))
        self.assertEqual(report[58:60],(3,1))
        self.assertEqual(w.ask[7],0)
        w.step(expected=INVALID)

    def test_partial_counts_fresh_attempts_and_stale_result_atomicity(self):
        w=Worker(self.module);w.read(b"abcdef")
        old=w.ask
        handle,lease,attempt=w.state[13:16]
        w.step(2);w.clock()
        self.assertEqual(w.pending,b"cdef")
        self.assertEqual(w.state[13:15],(handle,lease))
        self.assertNotEqual(w.state[15],attempt)
        w.step(2,op=old[0],sequence=old[1],expected=INVALID)
        w.step(5,expected=INVALID)
        w.step(-4096,expected=INVALID)
        w.step(0,reserved=(0,1,0),expected=INVALID)
        w.step(4)
        report,_=w.eof()
        self.assertEqual(report[19:25],(6,6,0,2,2,1))

    def test_would_block_and_interrupt_preserve_native_body(self):
        w=Worker(self.module);w.read(b"persistent")
        handle=w.state[13]
        attempts={w.state[15]}
        w.step(-errno.EINTR);w.clock()
        self.assertEqual(w.pending,b"persistent")
        self.assertNotIn(w.state[15],attempts);attempts.add(w.state[15])
        w.step(-errno.EAGAIN);w.clock()
        self.assertEqual(w.ask[5],6)
        w.poll(2)
        self.assertNotIn(w.state[15],attempts)
        self.assertEqual(w.state[13],handle)
        self.assertEqual(w.pending,b"persistent")
        w.step(10)
        report,_=w.eof()
        self.assertEqual(report[25:27],(1,1))

    def test_cancel_releases_lease_after_settled_write_and_closes(self):
        w=Worker(self.module);w.read(b"abcdefgh")
        w.step(3);w.clock()
        report,channels=w.cancel()
        self.assertEqual(report[10],2)
        self.assertEqual(report[19:22],(8,3,5))
        self.assertEqual(report[29:32],(1,1,1))
        self.assertEqual(report[34:37],(0,0,0))
        self.assertEqual(report[37:39],(1,1))
        self.assertEqual(report[58:60],(1,1))
        self.assertEqual(channels,[0,1,2])
        self.assertEqual(w.storage.bytes(),bytes(16384))
        self.assertEqual(w.ask[7],125)

    def test_deadline_wins_between_cancel_read_and_admission(self):
        w=Worker(self.module,timeout=100);w.clock(1000)
        w.poll(4);w.step(1)
        w.clock(1100)
        report,_=w.close_all()
        self.assertEqual(report[10],3)
        self.assertEqual(report[49],1)
        self.assertEqual(w.ask[7],124)

    def test_eof_empty_has_two_actual_terminal_retirements(self):
        w=Worker(self.module)
        report,_=w.eof()
        self.assertEqual(report[19:22],(0,0,0))
        self.assertEqual(report[58:60],(2,0))
        self.assertNotEqual(report[32],report[33])
        self.assertEqual(report[34:39],(2,2,2,1,1))

    def test_native_fatal_write_zero_and_epipe_settle_ownership(self):
        for actual,error in [(0,5),(-errno.EPIPE,errno.EPIPE)]:
            with self.subTest(actual=actual):
                w=Worker(self.module);w.read(b"unfinished")
                handle=w.state[13]
                w.step(actual)
                self.assertIsNone(w.payload_view(handle))
                report,channels=w.close_all()
                self.assertEqual(report[10:12],(4,error))
                self.assertEqual(report[19:22],(10,0,10))
                self.assertEqual(report[58:60],(1,1))
                self.assertEqual(channels,[0,1,2])
                self.assertEqual(w.ask[7],74)

    def test_close_error_does_not_retry_or_erase_cancellation(self):
        w=Worker(self.module);w.read(b"")
        self.assertEqual(w.ask[:3:2],(6,0))
        w.step(-errno.EINTR)
        self.assertEqual(w.ask[2],1)
        report,channels=w.close_all()
        self.assertEqual(channels,[1,2])
        self.assertEqual(report[10:12],(4,errno.EINTR))
        self.assertEqual(report[34:39],(2,2,2,1,1))
        self.assertEqual(report[52],3)
        w=Worker(self.module);w.clock();w.poll(4);w.step(1);w.clock()
        w.step(-errno.EINTR)
        report,_=w.close_all()
        self.assertEqual(report[10:12],(2,errno.EINTR))
        self.assertEqual(report[52],3)

    def test_native_atomic_guards_with_live_lease(self):
        w=Worker(self.module);w.read(b"owned")
        w.step(op=5,expected=INVALID)
        w.step(5,now=1,expected=INVALID)
        w.step(5,ready=2,expected=INVALID)
        old=w.snapshot()
        config=Buffer(struct.pack("<Q",100))
        code=self.module.pc_queued_worker_init(*flat([config,w.worker,w.ids,w.composition,w.storage,w.request]))
        self.assertEqual(code,INVALID);self.assertEqual(w.snapshot(),old)
        result=Buffer(struct.pack("<8Q",3,w.ask[1],1,0,0,0,0,0))
        source,short=Buffer(0),Buffer(511,fill=0xA7)
        code=self.module.pc_queued_worker_step(*flat([w.worker,w.ids,w.composition,w.storage,result,source,w.request,short]))
        self.assertEqual(code,CAPACITY);self.assertEqual(w.snapshot(),old)
        self.assertEqual(short.bytes(),bytes([0xA7])*511)
        args=flat([w.worker,w.ids,w.composition,w.storage])
        args += [w.request.ptr,64,source.ptr,source.size,w.request.ptr,w.request.size,w.report.ptr,w.report.size]
        self.assertEqual(self.module.pc_queued_worker_step(*args),4<<32)
        self.assertEqual(w.snapshot(),old)
        w.step(-errno.EAGAIN);w.clock()
        w.step(1,ready=1,expected=INVALID)
        w.step(4,ready=2,expected=INVALID)
        w.step(0,ready=2,expected=INVALID)
        w.step(1,ready=2);w.step(now=w.state[8]-1,expected=INVALID)
        w.clock();w.step(5);w.eof()

    def test_clock_bounds_and_read_extent_are_atomic(self):
        w=Worker(self.module,timeout=100)
        w.step(now=MASK-50,expected=INVALID)
        w.clock(1000);w.poll(1)
        w.step(4097,source=bytes(4097),expected=INVALID)
        w.step(4,source=b"bad",expected=CAPACITY)
        w.step(0);w.close_all()
        w=Worker(self.module);w.clock();w.poll(4);w.step(0)
        self.assertEqual(w.ask[0:3:2],(6,2))
        w.step();self.assertEqual(w.state[9],4)
        w.eof()

    def test_independent_byte_offset_reference_and_attempt_model(self):
        rng=random.Random(0x514C45415345)
        w=Worker(self.module,timeout=60_000_000_000)
        expected=bytearray();delivered=bytearray()
        seen_handles=set();seen_attempts=set()
        calls=partials=would_block=interrupts=0
        for frame in range(256):
            body=bytes(rng.randrange(256) for _ in range(rng.randrange(1,129)))
            expected.extend(body);w.read(body)
            handle,lease=w.state[13:15]
            self.assertNotIn(handle,seen_handles);seen_handles.add(handle)
            remaining=body
            while remaining:
                self.assertEqual(w.ask[0],3)
                self.assertEqual(w.pending,remaining)
                self.assertEqual(w.state[13:15],(handle,lease))
                self.assertNotIn(w.state[15],seen_attempts);seen_attempts.add(w.state[15])
                ledger,slot=w.payload_view(handle)
                self.assertEqual(ledger[1:],(0,0,0))
                self.assertEqual(slot[5:7],(0,1))
                self.assertEqual(w.storage.bytes()[slot[7]:slot[7]+slot[4]],body)
                choice=rng.randrange(6);calls+=1
                if choice==0:
                    interrupts+=1;w.step(-errno.EINTR);w.clock()
                elif choice==1:
                    would_block+=1;w.step(-errno.EAGAIN);w.clock();w.poll(2)
                else:
                    count=rng.randrange(1,len(remaining)+1)
                    if count<len(remaining):partials+=1
                    delivered.extend(remaining[:count]);remaining=remaining[count:]
                    w.step(count)
                    if remaining:w.clock()
            self.assertIsNone(w.payload_view(handle))
        report,_=w.eof()
        self.assertEqual(delivered,expected)
        self.assertEqual(report[19:22],(len(expected),len(expected),0))
        self.assertEqual(report[23:27],(calls,partials,would_block,interrupts))
        self.assertEqual(report[29:32],(256,256,256))
        self.assertEqual(report[58:60],(258,256))
        self.assertEqual(len(seen_attempts),calls)


# Reuse only test launcher mechanics; no callback executes in the child ELF.
import fcntl
import threading
import time
from test_effect_runtime_native import Carrier as _EffectCarrier

_queued_spec = importlib.util.spec_from_file_location(
    "pipecat_queued_runtime_builder", HIA_ROOT / "tools/build_queued_worker.py")
_queued_builder = importlib.util.module_from_spec(_queued_spec)
_queued_spec.loader.exec_module(_queued_builder)

_REPORT_FIELDS = {
    0: "magic", 1: "phase", 2: "operation", 3: "sequence",
    5: "timeout_ns", 6: "deadline_ns", 7: "started_ns", 8: "last_ns",
    9: "retired_channels", 10: "reason", 11: "last_errno",
    13: "active_handle", 14: "active_lease", 15: "active_attempt",
    16: "active_length", 17: "active_offset",
    19: "read_bytes", 20: "written_bytes", 21: "discarded_bytes",
    22: "read_calls", 23: "write_calls", 24: "partial_writes",
    25: "would_block", 26: "interruptions", 27: "poll_calls", 28: "clock_calls",
    29: "admitted_data", 30: "dequeued_data", 31: "retired_data",
    32: "root_terminal", 33: "child_terminal",
    34: "staged_terminals", 35: "published_terminals", 36: "retired_terminals",
    37: "child_cleanup", 38: "root_cleanup", 39: "graceful",
    42: "child_publish_order", 43: "child_cleanup_order",
    44: "root_publish_order", 45: "root_cleanup_order",
    46: "admitted_leases", 47: "retired_leases", 48: "released_refs",
    49: "cancellations", 51: "attempts", 52: "closes",
    58: "arena_retired_bodies", 59: "arena_retired_leases",
    61: "ready_observations", 62: "internal_error", 63: "owner_version",
}
_REQUIRED_CASES = frozenset((
    "pipe-eagain-eof", "socket-short-write-eof", "cancel-queued-pipe",
    "cancel-partial-socket", "absolute-deadline", "actual-poll-eintr",
    "control-eof", "actual-epipe", "cancel-before-ready-input",
    "full-observer", "multiple-body-generations",
))


class QueuedCarrier(_EffectCarrier):
    def decoded_report(self):
        if len(self.report) != 512:
            raise AssertionError(("queued report extent", len(self.report), self.returncode))
        values = words(bytes(self.report))
        if values[0] != 0x5043515752505431:
            raise AssertionError(("queued report magic", values[0]))
        return {name: values[index] for index, name in _REPORT_FIELDS.items()}


class SocketQueuedCarrier(QueuedCarrier):
    """Small primed stream socket forces a real short write of a 4 KiB body.

    A 4 KiB pipe write is atomic under PIPE_BUF and cannot establish short-write
    handling. The primed AF_UNIX stream fits only part of this admitted attempt.
    No test hook changes the running worker's syscall observations.
    """

    def __init__(self, binary, *, data):
        self.pid = None
        self.returncode = None
        self.output = bytearray()
        self.report = bytearray()
        self.created = time.monotonic()
        self.open_fds = set()
        self.reader = self.writer = self.cancel = self.observer = None
        self.prefix = b"P"

        def pipe():
            pair = os.pipe2(os.O_CLOEXEC)
            self.open_fds.update(pair)
            return pair

        try:
            inp, write_in = pipe()
            control, write_control = pipe()
            read_report, report = pipe()
            receiver, sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                sender.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1024)
                sender.setblocking(False)
                self.socket_capacity = sender.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF)
                read_out, out = receiver.detach(), sender.detach()
            finally:
                receiver.close()
                sender.close()
            self.open_fds.update((read_out, out))
            if os.write(out, self.prefix) != len(self.prefix):
                raise AssertionError("socket priming was partial")
            if len(data) > fcntl.fcntl(write_in, fcntl.F_GETPIPE_SZ):
                raise AssertionError("qualification input must fit priming pipe")
            if data and os.write(write_in, data) != len(data):
                raise AssertionError("input priming was partial")
            self.close_fd(write_in)
            self.reader, self.cancel, self.observer = read_out, write_control, read_report
            os.set_blocking(read_out, False)
            os.set_blocking(read_report, False)
            sources = (inp, out, control, report)
            high = [fcntl.fcntl(fd, fcntl.F_DUPFD_CLOEXEC, 16) for fd in sources]
            self.open_fds.update(high)
            actions = [(os.POSIX_SPAWN_DUP2, source, target)
                       for source, target in zip(high, (0, 1, 3, 4))]
            self.pid = os.posix_spawn(str(binary), [str(binary)], dict(os.environ),
                                      file_actions=actions)
            for fd in [*high, *sources]:
                self.close_fd(fd)
        except BaseException:
            self.close()
            raise


class QueuedCarrierNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.actual_results = []
        cls.temporary = tempfile.TemporaryDirectory(prefix="pipecat-hia-queued-effects-")
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.build = _queued_builder.build(
            Path(cls.temporary.name) / "carrier",
            native_output=os.environ.get("PIPECAT_HIA_BUILD_DIR"),
            hepta=os.environ.get("PIPECAT_HEPTA_ROOT"))
        cls.binary = Path(cls.build["executable"])

    @classmethod
    def tearDownClass(cls):
        names = {item["case"] for item in cls.actual_results}
        summary = dict(
            schema="pipecat.hia.queued-worker-execution.v1",
            actual_processes=len(cls.actual_results),
            required_cases=sorted(_REQUIRED_CASES),
            completed_cases=sorted(names),
            required_actual_cases_complete=names == _REQUIRED_CASES,
            executable_sha256=cls.build["executable_sha256"],
            source_files=cls.build["source_files"],
            inputs=cls.build["inputs"],
            compiler=cls.build["compiler"],
            owner_object_sha256=cls.build["owner_object_sha256"],
            carrier_object_sha256=cls.build["carrier_object_sha256"],
            build_claims=cls.build["claims"],
            results=cls.actual_results,
            host_runtime_callbacks=False, complete_effect_runtime=False,
            full_typed_frame_ownership=False, whole_program_hia=False,
            whole_project_rewritten=False,
        )
        destination = os.environ.get("PIPECAT_QUEUED_REPORT")
        if destination:
            Path(destination).write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        print("queued worker: " + json.dumps(
            {key: summary[key] for key in (
                "actual_processes", "required_actual_cases_complete",
                "executable_sha256", "whole_program_hia")}, sort_keys=True))

    def record(self, name, child, report):
        # Record only after each case's particular observations pass.
        self.assertNotIn(name, {item["case"] for item in self.actual_results})
        self.assertEqual(report["phase"], 2)
        self.assertEqual(report["operation"], 7)
        self.assertEqual(report["retired_channels"], 7)
        self.assertEqual(report["read_bytes"],
                         report["written_bytes"] + report["discarded_bytes"])
        self.assertEqual(report["admitted_data"], report["dequeued_data"])
        self.assertEqual(report["admitted_data"], report["retired_data"])
        self.assertEqual(report["admitted_leases"], report["retired_leases"])
        self.assertEqual(report["admitted_leases"], report["admitted_data"])
        self.assertEqual(report["arena_retired_leases"], report["admitted_leases"])
        self.assertEqual(report["arena_retired_bodies"],
                         report["retired_data"] + report["retired_terminals"])
        self.assertEqual(report["published_terminals"], report["retired_terminals"])
        self.assertEqual(report["released_refs"],
                         report["admitted_data"] + report["retired_terminals"])
        self.assertEqual((report["child_cleanup"], report["root_cleanup"]), (1, 1))
        self.assertEqual(report["closes"], 3)
        self.assertEqual(report["internal_error"], 0)
        self.assertEqual(report["owner_version"], 1)
        self.assertEqual(report["attempts"], report["write_calls"])
        for field in ("active_handle", "active_lease", "active_attempt",
                      "active_length", "active_offset"):
            self.assertEqual(report[field], 0, field)
        self.assertGreaterEqual(report["last_ns"], report["started_ns"])
        self.assertGreater(report["sequence"], report["clock_calls"])
        if report["reason"] == 1:
            self.assertEqual(report["graceful"], 1)
            self.assertEqual(report["staged_terminals"], 2)
            self.assertEqual(report["published_terminals"], 2)
            self.assertNotEqual(report["root_terminal"], report["child_terminal"])
            order = [report[field] for field in (
                "child_publish_order", "child_cleanup_order",
                "root_publish_order", "root_cleanup_order")]
            self.assertTrue(0 < order[0] < order[1] < order[2] < order[3], order)
        else:
            self.assertEqual(report["staged_terminals"], 0)
            self.assertEqual(report["published_terminals"], 0)
        self.actual_results.append(dict(
            case=name, exit=child.returncode,
            output_sha256=hashlib.sha256(child.output).hexdigest(), **report))

    def test_static_direct_owner_and_explicit_carrier_receipts(self):
        claims = self.build["claims"]
        self.assertTrue(claims["owner_direct_hia_machine_code"])
        self.assertFalse(claims["owner_assembler_used"])
        self.assertTrue(claims["carrier_assembly_used"])
        self.assertFalse(claims["whole_program_hia"])
        self.assertFalse(claims["host_runtime_callbacks_used"])
        self.assertFalse(claims["complete_effect_runtime"])
        self.assertFalse(claims["full_typed_frame_ownership"])
        inventory = self.build["executable_inventory"]
        self.assertEqual(inventory["undefined"], [])
        for key in ("dynamic", "interpreter", "executable_stack", "writable_executable_segment"):
            self.assertFalse(inventory[key], key)
        self.assertEqual(self.build["source_files"], _queued_builder.source_hashes())
        self.assertEqual(hashlib.sha256(self.binary.read_bytes()).hexdigest(),
                         self.build["executable_sha256"])

    def test_real_queue_pipe_eagain_and_eof(self):
        data = bytes(range(256)) * 32
        with QueuedCarrier(self.binary, data=data) as child:
            child.wait_poll(output_bytes=4096)
            out, _ = child.collect()
            self.assertEqual((out, child.returncode), (data, 0))
            report = child.decoded_report()
            self.assertEqual((report["read_bytes"], report["written_bytes"],
                              report["discarded_bytes"]), (8192, 8192, 0))
            self.assertEqual(report["admitted_data"], 2)
            self.assertGreaterEqual(report["would_block"], 1)
            self.record("pipe-eagain-eof", child, report)

    def test_real_socket_short_write_preserves_remaining_lease(self):
        data = bytes(range(256)) * 16
        with SocketQueuedCarrier(self.binary, data=data) as child:
            child.wait_poll()
            observed = child.available() - len(child.prefix)
            self.assertTrue(0 < observed < len(data), (observed, child.socket_capacity))
            out, _ = child.collect()
            self.assertEqual((out, child.returncode), (child.prefix + data, 0))
            report = child.decoded_report()
            self.assertEqual((report["read_bytes"], report["written_bytes"]), (4096, 4096))
            self.assertEqual(report["admitted_data"], 1)
            self.assertGreaterEqual(report["partial_writes"], 1)
            self.assertGreaterEqual(report["would_block"], 1)
            self.record("socket-short-write-eof", child, report)

    def test_real_cancellation_retires_second_queued_body(self):
        data = bytes(range(256)) * 32
        with QueuedCarrier(self.binary, data=data) as child:
            child.wait_poll(output_bytes=4096)
            os.write(child.cancel, b"C")
            self.assertEqual(child.wait_exit(), 125)
            out, _ = child.collect()
            self.assertEqual(out, data[:4096])
            report = child.decoded_report()
            self.assertEqual((report["reason"], report["written_bytes"],
                              report["discarded_bytes"], report["cancellations"]),
                             (2, 4096, 4096, 1))
            self.assertEqual(report["admitted_data"], 2)
            self.assertGreaterEqual(report["would_block"], 1)
            self.record("cancel-queued-pipe", child, report)

    def test_real_cancellation_after_socket_partial_acknowledgement(self):
        data = bytes(range(256)) * 16
        with SocketQueuedCarrier(self.binary, data=data) as child:
            child.wait_poll()
            observed = child.available() - len(child.prefix)
            self.assertTrue(0 < observed < len(data), observed)
            os.write(child.cancel, b"C")
            self.assertEqual(child.wait_exit(), 125)
            out, _ = child.collect()
            self.assertEqual(out, child.prefix + data[:observed])
            report = child.decoded_report()
            self.assertEqual((report["reason"], report["written_bytes"],
                              report["discarded_bytes"]), (2, observed, len(data) - observed))
            self.assertGreaterEqual(report["partial_writes"], 1)
            self.assertGreaterEqual(report["would_block"], 1)
            self.record("cancel-partial-socket", child, report)

    def test_real_deadline_retires_unwritten_queued_body(self):
        data = bytes(range(256)) * 32
        with QueuedCarrier(self.binary, data=data) as child:
            child.wait_poll(output_bytes=4096)
            self.assertEqual(child.wait_exit(), 124)
            out, _ = child.collect()
            self.assertEqual(out, data[:4096])
            report = child.decoded_report()
            self.assertEqual((report["reason"], report["discarded_bytes"]), (3, 4096))
            self.assertGreaterEqual(report["last_ns"], report["deadline_ns"])
            self.assertEqual(report["deadline_ns"] - report["started_ns"], 1_000_000_000)
            self.record("absolute-deadline", child, report)

    def test_real_signal_interruption_keeps_owner_live(self):
        with QueuedCarrier(self.binary, close_input=False) as child:
            switches = child.wait_poll()
            os.kill(child.pid, signal.SIGUSR1)
            child.wait_poll(after_switches=switches)
            os.write(child.cancel, b"C")
            child.collect()
            self.assertEqual(child.returncode, 125)
            report = child.decoded_report()
            self.assertEqual((report["reason"], report["admitted_data"]), (2, 0))
            self.assertGreaterEqual(report["interruptions"], 1)
            self.record("actual-poll-eintr", child, report)

    def test_real_control_eof_preserves_data_and_terminal_delivery(self):
        data = b"control EOF keeps queue bytes" * 100
        with QueuedCarrier(self.binary, data=data, cancel_eof=True) as child:
            out, _ = child.collect()
            self.assertEqual((out, child.returncode), (data, 0))
            report = child.decoded_report()
            self.assertEqual((report["reason"], report["cancellations"]), (1, 0))
            self.record("control-eof", child, report)

    def test_real_epipe_disposes_body_after_failed_attempt(self):
        data = b"broken output retains no body" * 100
        with QueuedCarrier(self.binary, data=data, broken_output=True) as child:
            child.collect()
            self.assertEqual(child.returncode, 74)
            report = child.decoded_report()
            self.assertEqual((report["reason"], report["last_errno"],
                              report["written_bytes"], report["discarded_bytes"]),
                             (4, errno.EPIPE, 0, len(data)))
            self.record("actual-epipe", child, report)

    def test_real_cancel_has_priority_over_primed_input(self):
        with QueuedCarrier(self.binary, data=b"already ready", cancel_byte=True) as child:
            out, _ = child.collect()
            self.assertEqual((out, child.returncode), (b"", 125))
            report = child.decoded_report()
            self.assertEqual((report["reason"], report["read_bytes"],
                              report["admitted_data"], report["cancellations"]), (2, 0, 0, 1))
            self.record("cancel-before-ready-input", child, report)

    def test_full_observer_does_not_delay_native_retirement(self):
        with QueuedCarrier(self.binary, data=b"settled queue", full_observer=True) as child:
            self.assertEqual(child.wait_exit(), 0)
            out, report = child.collect()
            self.assertEqual(out, b"settled queue")
            self.assertEqual(report, b"R" * 4096)
            self.actual_results.append(dict(
                case="full-observer", exit=0, observed_report=False,
                output_sha256=hashlib.sha256(out).hexdigest()))

    def test_real_reuse_across_multiple_arena_generations(self):
        data = bytes(range(256)) * 256
        errors = []
        with QueuedCarrier(self.binary, close_input=False) as child:
            def feed():
                try:
                    offset = 0
                    while offset < len(data):
                        offset += os.write(child.writer, data[offset:offset + 8192])
                except BaseException as error:
                    errors.append(repr(error))
                finally:
                    child.close_fd(child.writer)
                    child.writer = None
            thread = threading.Thread(target=feed, daemon=True)
            thread.start()
            try:
                out, _ = child.collect()
            finally:
                thread.join(3)
            self.assertFalse(thread.is_alive(), "input thread did not settle")
            self.assertEqual(errors, [])
            self.assertEqual((out, child.returncode), (data, 0))
            report = child.decoded_report()
            self.assertEqual((report["read_bytes"], report["written_bytes"]), (len(data), len(data)))
            self.assertGreaterEqual(report["admitted_data"], 16)
            self.record("multiple-body-generations", child, report)


if __name__ == "__main__":
    unittest.main()
