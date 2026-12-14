"""Direct HIA owner transitions plus actual Linux syscall-carrier qualification."""
from __future__ import annotations

import array
import ctypes as C
import fcntl
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import select
import signal
import struct
import tempfile
import termios
import threading
import time
import unittest
from unittest.mock import patch

from native import Buffer, HIA_ROOT, load_module

_spec = importlib.util.spec_from_file_location("pipecat_effect_runtime_builder",
                                               HIA_ROOT / "tools/build_effect_runtime.py")
_builder = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_builder)

MASK64 = (1 << 64) - 1
INVALID = 0x80000001
CAPACITY = 0x80000002
REPORT_MAGIC = int.from_bytes(b"PIEFXR01", "little")
REPORT_FIELDS = ("magic", "reason", "read_bytes", "written_bytes", "discarded_bytes",
                 "read_calls", "write_calls", "partial_writes", "would_block",
                 "poll_calls", "clock_calls", "generations", "retired_generations",
                 "retired_channels", "started_ns", "last_ns", "last_errno",
                 "final_sequence", "cancellations", "retried_interruptions")


def words(buffer):
    raw = buffer.bytes() if isinstance(buffer, Buffer) else buffer
    return struct.unpack("<" + "Q" * (len(raw) // 8), raw)


class Owner:
    calls = 0

    def __init__(self, library, timeout=1000000):
        self.library = library
        self.state, self.request, self.report = Buffer(256), Buffer(64, fill=0xAA), Buffer(160, fill=0xBB)
        status = library.pc_effect_owner_init(self.state.ptr, self.state.size,
                                              self.request.ptr, self.request.size, timeout)
        Owner.calls += 1
        if status:
            raise AssertionError(("init", status))
        self.check()

    def check(self):
        for value in (self.state, self.request, self.report):
            value.assert_canaries()

    @property
    def ask(self):
        return words(self.request)

    @property
    def fields(self):
        return words(self.state)

    def snapshot(self):
        return self.state.bytes(), self.request.bytes(), self.report.bytes()

    def step(self, status=0, *, now=0, ready=0, op=None, sequence=None):
        asked = self.ask
        result = Buffer(struct.pack("<8Q", asked[0] if op is None else op,
                                    asked[1] if sequence is None else sequence,
                                    status & MASK64, now, ready, 0, 0, 0))
        before_result = result.bytes()
        code = self.library.pc_effect_owner_step(
            self.state.ptr, self.state.size, result.ptr, result.size,
            self.request.ptr, self.request.size, self.report.ptr, self.report.size)
        Owner.calls += 1
        self.check()
        result.assert_canaries()
        if result.bytes() != before_result:
            raise AssertionError("borrowed syscall result was modified")
        return code

    def accept(self, status=0, **kwargs):
        result = self.step(status, **kwargs)
        if result:
            raise AssertionError(("step", self.ask, result))

    def clock(self, now):
        if self.ask[0] != 1:
            raise AssertionError(("expected clock", self.ask))
        self.accept(now=now)

    def poll(self, ready, status=None, *, advance=True):
        if self.ask[0] != 4:
            raise AssertionError(("expected poll", self.ask))
        self.accept(((ready & 7).bit_count() or 1) if status is None else status, ready=ready)
        if advance and self.ask[0] == 1 and ready and not (ready & 8):
            self.clock(self.fields[21] + 1)

    def read_pending(self, size=8192):
        self.clock(100)
        self.poll(1)
        if self.ask[0] != 2:
            raise AssertionError(self.ask)
        self.accept(size)
        self.clock(200)
        if self.ask[0] != 3:
            raise AssertionError(self.ask)

    def close_all(self):
        pending, offset, active = self.fields[6], self.fields[7], self.fields[24]
        channels = []
        while self.ask[0] == 6:
            if (self.fields[6], self.fields[7], self.fields[24]) != (pending, offset, active):
                raise AssertionError("payload retired before outstanding close settled")
            channel = self.ask[2]
            if channel in channels:
                raise AssertionError("descriptor close retried")
            channels.append(channel)
            self.accept()
        if self.ask[0] != 7:
            raise AssertionError(("expected final report", self.ask))
        return dict(zip(REPORT_FIELDS, words(self.report))), channels


class Carrier:
    """Test-only launcher. No host callback participates in the running ELF."""

    def __init__(self, binary, *, data=b"", close_input=True, cancel_eof=False,
                 cancel_byte=False, broken_output=False, full_observer=False):
        self.pid = None
        self.returncode = None
        self.output = bytearray()
        self.report = bytearray()
        self.created = time.monotonic()
        self.open_fds = set()
        self.reader = self.writer = self.cancel = self.observer = None

        def pipe():
            pair = os.pipe2(os.O_CLOEXEC)
            self.open_fds.update(pair)
            return pair

        inp, write_in = pipe()
        read_out, out = pipe()
        control, write_control = pipe()
        read_report, report = pipe()
        capacity = fcntl.fcntl(write_in, fcntl.F_GETPIPE_SZ)
        if len(data) > capacity:
            raise AssertionError("qualification input must fit in its priming pipe")
        if fcntl.fcntl(out, fcntl.F_SETPIPE_SZ, 4096) != 4096:
            raise AssertionError("qualification needs a one-page output pipe")
        if data and os.write(write_in, data) != len(data):
            raise AssertionError("input priming was partial")
        if full_observer:
            report_capacity = fcntl.fcntl(report, fcntl.F_SETPIPE_SZ, 4096)
            if os.write(report, b"R" * report_capacity) != report_capacity:
                raise AssertionError("observer priming was partial")
        if cancel_byte:
            os.write(write_control, b"C")
        if close_input:
            self.close_fd(write_in)
        else:
            self.writer = write_in
        if cancel_eof:
            self.close_fd(write_control)
        else:
            self.cancel = write_control
        if broken_output:
            self.close_fd(read_out)
        else:
            self.reader = read_out
            os.set_blocking(read_out, False)
        self.observer = read_report
        os.set_blocking(read_report, False)
        sources = [inp, out, control, report]
        high = [fcntl.fcntl(fd, fcntl.F_DUPFD_CLOEXEC, 16) for fd in sources]
        self.open_fds.update(high)
        actions = [(os.POSIX_SPAWN_DUP2, source, target)
                   for source, target in zip(high, (0, 1, 3, 4))]
        try:
            self.pid = os.posix_spawn(str(binary), [str(binary)], dict(os.environ), file_actions=actions)
        except BaseException:
            self.close()
            raise
        for fd in high + sources:
            self.close_fd(fd)

    def close_fd(self, fd):
        if fd is not None and fd in self.open_fds:
            os.close(fd)
            self.open_fds.remove(fd)

    def poll_exit(self):
        if self.returncode is None and self.pid is not None:
            pid, status = os.waitpid(self.pid, os.WNOHANG)
            if pid:
                self.returncode = os.waitstatus_to_exitcode(status)
        return self.returncode

    def available(self):
        if self.reader is None:
            return 0
        value = array.array("i", [0])
        fcntl.ioctl(self.reader, termios.FIONREAD, value, True)
        return value[0]

    def wait_poll(self, *, output_bytes=None, after_switches=None):
        # Observe our own sleeping child. After signal delivery, a later
        # voluntary block distinguishes a retried poll from the same syscall
        # invocation still visible before the child has handled the signal.
        deadline = time.monotonic() + 0.8
        while time.monotonic() < deadline:
            if self.poll_exit() is not None:
                raise AssertionError(("carrier exited before poll", self.returncode))
            status = dict(line.split(":", 1) for line in
                          Path(f"/proc/{self.pid}/status").read_text().splitlines()
                          if ":" in line)
            switches = int(status["voluntary_ctxt_switches"])
            sleeping = status["State"].split()[0] == "S"
            current = Path(f"/proc/{self.pid}/syscall").read_text().split()
            later = after_switches is None or switches > after_switches
            if sleeping and later and current and current[0] == "7":
                if output_bytes is None or self.available() == output_bytes:
                    return switches
            time.sleep(0.001)
        raise AssertionError("carrier did not block in actual Linux poll before its deadline")

    def wait_exit(self, timeout=5):
        deadline = time.monotonic() + timeout
        while self.poll_exit() is None:
            if time.monotonic() >= deadline:
                raise AssertionError("native effect carrier did not exit")
            time.sleep(0.002)
        return self.returncode

    def collect(self, timeout=5):
        readers = {}
        if self.reader is not None:
            readers[self.reader] = self.output
        if self.observer is not None:
            readers[self.observer] = self.report
        deadline = time.monotonic() + timeout
        while readers:
            if time.monotonic() >= deadline:
                raise AssertionError("native effect output did not close")
            ready, _, _ = select.select(list(readers), [], [], min(0.05, max(0, deadline-time.monotonic())))
            for fd in ready:
                chunk = os.read(fd, 65536)
                if chunk:
                    readers[fd].extend(chunk)
                else:
                    del readers[fd]
            self.poll_exit()
        self.wait_exit(max(0.01, deadline - time.monotonic()))
        return bytes(self.output), bytes(self.report)

    def decoded_report(self):
        if len(self.report) != 160:
            raise AssertionError(("report extent", len(self.report), self.report))
        value = dict(zip(REPORT_FIELDS, words(bytes(self.report))))
        if value["magic"] != REPORT_MAGIC:
            raise AssertionError(("report magic", value))
        return value

    def close(self):
        if self.pid is not None and self.poll_exit() is None:
            os.kill(self.pid, signal.SIGKILL)
            os.waitpid(self.pid, 0)
            self.returncode = -signal.SIGKILL
        for fd in list(self.open_fds):
            self.close_fd(fd)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()


class EffectRuntimeTests(unittest.TestCase):
    actual_results = []

    @classmethod
    def setUpClass(cls):
        cls.actual_results = []
        Owner.calls = 0
        cls.temporary = tempfile.TemporaryDirectory(prefix="pipecat-hia-effects-")
        cls.addClassCleanup(cls.temporary.cleanup)
        cls.build = _builder.build(Path(cls.temporary.name) / "carrier",
                                   native_output=os.environ.get("PIPECAT_HIA_BUILD_DIR"),
                                   hepta=os.environ.get("PIPECAT_HEPTA_ROOT"))
        cls.binary = Path(cls.build["executable"])
        with patch.dict(os.environ, PIPECAT_HIA_BUILD_DIR=cls.build["native_output"]):
            cls.library = load_module("runtime/effect_owner")

    @classmethod
    def tearDownClass(cls):
        summary = dict(schema="pipecat.hia.effect-runtime-execution.v1",
                       owner_calls=Owner.calls, actual_processes=len(cls.actual_results),
                       executable_sha256=cls.build["executable_sha256"],
                       build_claims=cls.build["claims"], results=cls.actual_results,
                       source_files=cls.build["source_files"], compiler=cls.build["compiler"],
                       owner_object_sha256=cls.build["owner_object_sha256"],
                       carrier_object_sha256=cls.build["carrier_object_sha256"],
                       actual_syscalls=bool(cls.actual_results),
                       required_actual_cases_complete=len(cls.actual_results) == 9,
                       host_runtime_callbacks=False,
                       complete_effect_runtime=False, whole_program_hia=False)
        destination = os.environ.get("PIPECAT_EFFECT_REPORT")
        if destination:
            Path(destination).write_text(json.dumps(summary, indent=2, sort_keys=True) + "\n")
        print("effect runtime: " + json.dumps({key: summary[key] for key in
              ("owner_calls", "actual_processes", "executable_sha256", "complete_effect_runtime",
               "whole_program_hia")}, sort_keys=True))

    def record(self, name, child):
        report = child.decoded_report()
        self.assertEqual(report["read_bytes"], report["written_bytes"] + report["discarded_bytes"])
        self.assertEqual(report["generations"], report["retired_generations"])
        self.assertEqual(report["retired_channels"], 7)
        self.assertGreater(report["final_sequence"], report["clock_calls"])
        self.assertGreaterEqual(report["last_ns"], report["started_ns"])
        self.actual_results.append(dict(case=name, exit=child.returncode,
                                       output_sha256=hashlib.sha256(child.output).hexdigest(), **report))
        return report

    def reject_atomic(self, owner, status=0, **kwargs):
        before = owner.snapshot()
        self.assertEqual(owner.step(status, **kwargs), INVALID)
        self.assertEqual(owner.snapshot(), before)

    def test_01_hia_and_carrier_claims_stay_separate(self):
        claims = self.build["claims"]
        self.assertTrue(claims["owner_direct_hia_machine_code"])
        self.assertFalse(claims["owner_assembler_used"])
        self.assertTrue(claims["carrier_assembly_used"])
        self.assertFalse(claims["whole_program_hia"])
        self.assertFalse(claims["complete_effect_runtime"])
        self.assertEqual(self.build["executable_inventory"]["undefined"], [])
        self.assertFalse(self.build["executable_inventory"]["dynamic"])
        self.assertFalse(self.build["executable_inventory"]["interpreter"])
        self.assertFalse(self.build["executable_inventory"]["executable_stack"])
        self.assertFalse(self.build["executable_inventory"]["writable_executable_segment"])
        self.assertEqual(self.build["source_files"], _builder.source_hashes())
        self.assertEqual(hashlib.sha256(self.binary.read_bytes()).hexdigest(), self.build["executable_sha256"])

    def test_02_stale_wrong_and_impossible_results_are_atomic(self):
        owner = Owner(self.library)
        self.reject_atomic(owner, sequence=owner.ask[1] + 1)
        self.reject_atomic(owner, op=2)
        self.reject_atomic(owner, -4096)
        self.reject_atomic(owner, 1)
        self.reject_atomic(owner, now=MASK64)
        owner.clock(100)
        self.reject_atomic(owner, 4, ready=1)
        self.reject_atomic(owner, 0, ready=1)
        self.reject_atomic(owner, 1, ready=0)
        self.reject_atomic(owner, 1, ready=2)
        self.reject_atomic(owner, -4, ready=1)
        owner.poll(1)
        self.reject_atomic(owner, 65537)
        owner.accept(8192)
        self.reject_atomic(owner, now=99)
        owner.clock(200)
        self.reject_atomic(owner, 8193)
        C.memmove(C.c_void_p(owner.state.ptr.value + 192), struct.pack("<Q", 2), 8)
        self.reject_atomic(owner, 1)

    def test_03_partial_write_generation_and_would_block(self):
        owner = Owner(self.library)
        owner.read_pending()
        self.assertEqual(owner.ask[2:5], (1, 0, 8192))
        self.assertEqual(owner.fields[24], 1)
        owner.accept(4096)
        self.assertEqual((owner.fields[6], owner.fields[7], owner.fields[9]), (8192, 4096, 4096))
        self.assertEqual(owner.fields[25], 0)
        owner.clock(300)
        self.assertEqual(owner.ask[2:5], (1, 4096, 4096))
        owner.accept(-11)
        self.assertEqual((owner.fields[6], owner.fields[7], owner.fields[24]), (8192, 4096, 1))
        owner.clock(400)
        self.assertEqual(owner.ask[0], 4)
        self.assertEqual(owner.ask[5], 6)
        owner.poll(2)
        self.assertEqual(owner.ask[2:5], (1, 4096, 4096))
        owner.accept(4096)
        self.assertEqual((owner.fields[6], owner.fields[7], owner.fields[24], owner.fields[25]), (0, 0, 0, 1))
        owner.clock(500)
        self.assertEqual(owner.ask[5], 5)
        owner.poll(1)
        owner.accept(0)
        report, channels = owner.close_all()
        self.assertEqual(channels, [0, 1, 2])
        self.assertEqual((report["read_bytes"], report["written_bytes"], report["discarded_bytes"]), (8192, 8192, 0))
        self.assertEqual((report["partial_writes"], report["would_block"]), (1, 1))
        self.assertEqual(owner.ask[7], 0)
        self.reject_atomic(owner)

    def test_04_cancel_priority_and_retirement_fence(self):
        owner = Owner(self.library)
        owner.read_pending()
        owner.accept(4096)
        owner.clock(300)
        owner.accept(-11)
        owner.clock(400)
        owner.poll(6, 2)
        self.assertEqual(owner.ask[0], 5)
        self.reject_atomic(owner, 2)
        owner.accept(1)
        self.assertEqual(owner.ask[0], 6)
        self.assertEqual((owner.fields[6], owner.fields[7], owner.fields[24]), (8192, 4096, 1))
        report, channels = owner.close_all()
        self.assertEqual(channels, [0, 1, 2])
        self.assertEqual((report["reason"], report["discarded_bytes"], report["cancellations"]), (2, 4096, 1))
        self.assertEqual(owner.ask[7], 125)

    def test_05_cancel_pipe_eof_does_not_cancel_payload(self):
        owner = Owner(self.library)
        owner.clock(100)
        owner.poll(5, 2)
        self.assertEqual(owner.ask[0], 5)
        owner.accept(0)
        self.assertEqual(owner.ask[0:1] + owner.ask[2:3], (6, 2))
        owner.accept(0)
        owner.clock(200)
        self.assertEqual(owner.ask[5], 1)
        owner.poll(1)
        owner.accept(0)
        report, channels = owner.close_all()
        self.assertEqual(channels, [0, 1])
        self.assertEqual((report["reason"], report["cancellations"]), (1, 0))

    def test_06_retry_interruptions_preserve_deadline_and_offset(self):
        owner = Owner(self.library)
        owner.accept(-4)
        self.assertEqual(owner.ask[0], 1)
        owner.clock(100)
        deadline = owner.fields[4]
        owner.accept(-4)
        owner.clock(200)
        owner.poll(1)
        owner.accept(-4)
        owner.clock(300)
        owner.poll(1)
        owner.accept(-11)
        owner.clock(400)
        owner.poll(1)
        owner.accept(8192)
        owner.clock(500)
        owner.accept(2048)
        owner.clock(600)
        owner.accept(-4)
        self.assertEqual((owner.fields[6], owner.fields[7], owner.fields[24]), (8192, 2048, 1))
        owner.clock(700)
        owner.poll(4)
        owner.accept(-4)
        owner.clock(800)
        owner.poll(4)
        owner.accept(-11)
        owner.clock(900)
        owner.poll(4)
        owner.accept(1)
        report, _ = owner.close_all()
        self.assertEqual(owner.fields[4], deadline)
        self.assertEqual(report["retried_interruptions"], 5)
        self.assertEqual(report["would_block"], 2)
        self.assertEqual(report["discarded_bytes"], 6144)

    def test_07_deadline_zero_write_and_io_error(self):
        for failure in ("deadline", "deadline-after-readiness", "zero-write", "broken-pipe", "poll-invalid"):
            with self.subTest(failure=failure):
                owner = Owner(self.library, timeout=1000)
                owner.read_pending()
                if failure == "deadline":
                    owner.accept(-11)
                    owner.clock(1100)
                elif failure == "deadline-after-readiness":
                    owner.accept(-11)
                    owner.clock(300)
                    owner.poll(2, advance=False)
                    self.assertEqual(owner.ask[0], 1)
                    owner.clock(1100)
                elif failure == "poll-invalid":
                    owner.accept(-11)
                    owner.clock(300)
                    owner.poll(8, 1)
                else:
                    owner.accept(0 if failure == "zero-write" else -32)
                report, _ = owner.close_all()
                self.assertEqual(report["discarded_bytes"], 8192)
                self.assertEqual(report["written_bytes"], 0)
                self.assertEqual(report["reason"], 3 if failure.startswith("deadline") else 4)
                self.assertEqual(report["last_errno"], {"deadline": 0, "deadline-after-readiness": 0, "zero-write": 5, "broken-pipe": 32, "poll-invalid": 9}[failure])
                self.assertEqual(owner.ask[7], 124 if failure.startswith("deadline") else 74)

    def test_08_close_errors_settle_without_retry(self):
        owner = Owner(self.library)
        owner.clock(100)
        owner.poll(4)
        owner.accept(1)
        self.assertEqual(owner.ask[2], 0)
        owner.accept(-4)
        self.assertEqual(owner.ask[2], 1)
        owner.accept(-9)
        self.assertEqual(owner.ask[2], 2)
        owner.accept()
        self.assertEqual(owner.ask[0], 7)
        report = dict(zip(REPORT_FIELDS, words(owner.report)))
        self.assertEqual((report["reason"], report["last_errno"], report["retired_channels"]), (2, 9, 7))
        self.assertEqual(owner.ask[7], 125)

    def test_09_capacity_and_foreign_guards_are_atomic(self):
        fn = self.library.pc_effect_owner_init
        for state_size, request_size, timeout, expected in ((255, 64, 1, CAPACITY),
                (256, 63, 1, CAPACITY), (256, 64, 0, INVALID), (256, 64, 60000000001, INVALID)):
            state, request = Buffer(state_size, fill=0xA5), Buffer(request_size, fill=0x5A)
            before = state.bytes(), request.bytes()
            self.assertEqual(fn(state.ptr, state.size, request.ptr, request.size, timeout), expected)
            self.assertEqual((state.bytes(), request.bytes()), before)
            state.assert_canaries(); request.assert_canaries()
        owner = Owner(self.library)
        before = owner.snapshot()
        self.assertEqual(fn(owner.state.ptr, 256, owner.request.ptr, 64, 1), INVALID)
        self.assertEqual(owner.snapshot(), before)
        for index, extent in enumerate((255, 63, 63, 159)):
            buffers = [owner.state, Buffer(struct.pack("<8Q", 1, 1, 0, 100, 0, 0, 0, 0)), owner.request, owner.report]
            args = []
            for j, buffer in enumerate(buffers):
                args.extend((buffer.ptr, extent if j == index else buffer.size))
            before = owner.snapshot()
            self.assertEqual(self.library.pc_effect_owner_step(*args), CAPACITY)
            self.assertEqual(owner.snapshot(), before)
        before = owner.snapshot()
        self.assertEqual(fn(None, 256, owner.request.ptr, 64, 1), 2 << 32)
        self.assertEqual(fn(C.c_void_p(1), 1048577, owner.request.ptr, 64, 1), 1 << 32)
        self.assertEqual(fn(C.c_void_p(MASK64 - 127), 256, owner.request.ptr, 64, 1), 3 << 32)
        self.assertEqual(fn(owner.state.ptr, 256, owner.state.ptr, 64, 1), 4 << 32)
        self.assertEqual(self.library.pc_effect_owner_step(
            owner.state.ptr, 256, owner.state.ptr, 64, owner.request.ptr, 64, owner.report.ptr, 160), 4 << 32)
        self.assertEqual(owner.snapshot(), before)
        owner.check()

    def test_10_real_partial_write_eagain_eof(self):
        data = bytes(range(256)) * 32
        with Carrier(self.binary, data=data) as child:
            child.wait_poll(output_bytes=4096)
            out, _ = child.collect()
            self.assertEqual(out, data)
            self.assertEqual(child.returncode, 0)
            report = self.record("partial-write-eagain-eof", child)
            self.assertEqual(report["reason"], 1)
            self.assertGreaterEqual(report["partial_writes"], 1)
            self.assertGreaterEqual(report["would_block"], 1)
            self.assertEqual(report["discarded_bytes"], 0)

    def test_11_real_cancellation_while_output_is_blocked(self):
        data = bytes(range(256)) * 32
        with Carrier(self.binary, data=data) as child:
            child.wait_poll(output_bytes=4096)
            os.write(child.cancel, b"C")
            self.assertEqual(child.wait_exit(), 125)
            out, _ = child.collect()
            self.assertEqual(out, data[:4096])
            report = self.record("cancel-blocked-write", child)
            self.assertEqual((report["reason"], report["discarded_bytes"], report["cancellations"]), (2, 4096, 1))
            self.assertGreaterEqual(report["would_block"], 1)

    def test_12_real_absolute_monotonic_deadline(self):
        data = bytes(range(256)) * 32
        with Carrier(self.binary, data=data) as child:
            child.wait_poll(output_bytes=4096)
            self.assertEqual(child.wait_exit(), 124)
            out, _ = child.collect()
            self.assertEqual(out, data[:4096])
            report = self.record("deadline-blocked-write", child)
            self.assertEqual(report["reason"], 3)
            self.assertEqual(report["discarded_bytes"], 4096)
            self.assertGreaterEqual(report["last_ns"], report["started_ns"] + 1000000000)
            self.assertLess(time.monotonic() - child.created, 5)

    def test_13_real_signal_interrupts_poll_then_cancels(self):
        with Carrier(self.binary, close_input=False) as child:
            switches = child.wait_poll()
            os.kill(child.pid, signal.SIGUSR1)
            child.wait_poll(after_switches=switches)
            os.write(child.cancel, b"C")
            child.collect()
            self.assertEqual(child.returncode, 125)
            report = self.record("actual-signal-eintr", child)
            self.assertGreaterEqual(report["retried_interruptions"], 1)
            self.assertEqual(report["read_bytes"], 0)

    def test_14_real_cancel_control_eof_keeps_streaming(self):
        data = b"control EOF is distinct from cancellation\0" * 100
        with Carrier(self.binary, data=data, cancel_eof=True) as child:
            out, _ = child.collect()
            self.assertEqual(out, data)
            self.assertEqual(child.returncode, 0)
            report = self.record("control-eof", child)
            self.assertEqual(report["reason"], 1)
            self.assertEqual(report["cancellations"], 0)

    def test_15_real_epipe_is_observed_before_retirement(self):
        with Carrier(self.binary, data=b"retained until close" * 128, broken_output=True) as child:
            child.collect()
            self.assertEqual(child.returncode, 74)
            report = self.record("actual-epipe", child)
            self.assertEqual((report["reason"], report["last_errno"]), (4, 32))
            self.assertEqual(report["written_bytes"], 0)
            self.assertGreater(report["discarded_bytes"], 0)

    def test_16_real_cancel_has_priority_over_ready_input(self):
        with Carrier(self.binary, data=b"input is already ready", cancel_byte=True) as child:
            out, _ = child.collect()
            self.assertEqual((out, child.returncode), (b"", 125))
            report = self.record("simultaneous-cancel-input", child)
            self.assertEqual((report["reason"], report["read_bytes"], report["generations"]), (2, 0, 0))

    def test_17_full_diagnostic_pipe_cannot_hold_payload_retirement(self):
        with Carrier(self.binary, data=b"done", full_observer=True) as child:
            self.assertEqual(child.wait_exit(), 0)
            out, report = child.collect()
            self.assertEqual(out, b"done")
            self.assertEqual(report, b"R" * 4096)
            self.actual_results.append(dict(case="full-observer-best-effort", exit=child.returncode,
                                            observed_report=False, output_sha256=hashlib.sha256(out).hexdigest()))

    def test_18_real_multiple_payload_generations(self):
        data = bytes(range(256)) * 1024
        errors = []
        with Carrier(self.binary, close_input=False) as child:
            def feed():
                try:
                    offset = 0
                    while offset < len(data):
                        count = os.write(child.writer, data[offset:offset + 8192])
                        offset += count
                except BaseException as error:
                    errors.append(repr(error))
                finally:
                    child.close_fd(child.writer)
                    child.writer = None
            thread = threading.Thread(target=feed, daemon=True)
            thread.start()
            out, _ = child.collect()
            thread.join(5)
            self.assertFalse(thread.is_alive())
            self.assertEqual(errors, [])
            self.assertEqual((out, child.returncode), (data, 0))
            report = self.record("multiple-payload-generations", child)
            self.assertGreaterEqual(report["generations"], 4)
            self.assertEqual(report["read_bytes"], len(data))
            self.assertEqual(report["discarded_bytes"], 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)

