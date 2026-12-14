"""Execute the default HIA turn controller against source contract traces."""
from __future__ import annotations

import ctypes as C
from dataclasses import dataclass
import random
import struct
import unittest

from native import load_module


U64_MAX = (1 << 64) - 1
MS = 1_000_000
DAY = 86_400_000_000_000
MAGIC = int.from_bytes(b"HIATURN1", "little")
STATE_ERROR, ARG_ERROR, CAPACITY_ERROR, UTF8_ERROR, ACTIVE_ERROR = range(0x80000001, 0x80000006)
WHITESPACE = set(range(9, 14)) | {32, 133, 160, 5760, 8232, 8233, 8239, 8287, 12288} | set(range(8192, 8203))


def stopped(reason=1, emit=True):
    return 8 | (16 if emit else 0) | (reason << 8)


def sat_add(a, b):
    return min(U64_MAX, a + b)


class Guarded:
    def __init__(self, value):
        data = b"\xcd" * value if isinstance(value, int) else bytes(value)
        self.size = len(data)
        self.prefix, self.suffix = b"\xa9" * 31, b"\x5e" * 33
        self.storage = C.create_string_buffer(self.prefix + data + self.suffix)
        self.pointer = C.addressof(self.storage) + len(self.prefix)
        self.initial = self.storage.raw

    @property
    def args(self):
        return self.pointer, self.size

    def bytes(self):
        return self.storage.raw[len(self.prefix):len(self.prefix) + self.size]

    def check(self, test, unchanged=False):
        test.assertEqual(self.storage.raw[:len(self.prefix)], self.prefix)
        test.assertEqual(self.storage.raw[len(self.prefix) + self.size:-1], self.suffix)
        if unchanged:
            test.assertEqual(self.storage.raw, self.initial)


@dataclass
class ReferenceController:
    """Separate field-based translation of controller.rs's default strategy path.

    This oracle uses optional deadlines and booleans, rather than the HIA packed
    state representation. It is not claimed to execute the Rust implementation.
    """

    speech_timeout: int = 600 * MS
    stt_timeout: int = 0
    vad_stop_duration: int = 200 * MS
    stop_timeout: int = 5000 * MS
    config: int = 11
    now: int = 0
    active: bool = False
    model_complete: bool = False
    vad_observed: bool = False
    speaking: bool = False
    has_text: bool = False
    finalized: bool = False
    interim_pending: bool = False
    vad_stopped_at: int | None = None
    speech_deadline: int | None = None
    stt_deadline: int | None = None
    stt_safety_deadline: int | None = None
    watchdog_deadline: int | None = None
    external_stop: bool | None = None

    def clear_pending(self):
        self.model_complete = self.finalized = False
        self.vad_stopped_at = self.speech_deadline = None
        self.stt_deadline = self.stt_safety_deadline = self.external_stop = None

    def touch(self):
        if self.active:
            self.watchdog_deadline = sat_add(self.now, self.stop_timeout)

    def start(self, emit):
        if self.active:
            return 0
        self.active = True
        self.has_text = self.interim_pending = False
        if not self.speaking:
            self.vad_observed = False
        self.clear_pending()
        self.touch()
        return 1 | (2 if emit else 0) | (4 if emit and self.config & 8 else 0)

    def finish(self, emit, reason):
        active = self.active
        self.active = self.vad_observed = self.speaking = False
        self.has_text = self.interim_pending = False
        self.clear_pending()
        self.watchdog_deadline = None
        return stopped(reason, emit) if active else 0

    def model_ready(self):
        return not self.config & 16 or not self.vad_observed or self.model_complete

    def advance(self, now):
        self.now = max(self.now, now)
        if not self.active or self.speaking:
            return 0
        wait = bool(self.config & 1)
        if self.has_text or not wait:
            if self.external_stop is not None and (not self.interim_pending or not wait):
                return self.finish(self.external_stop, 3)
            if (self.model_ready() and self.speech_deadline is not None
                    and self.now >= self.speech_deadline
                    and (not wait or self.stt_deadline is not None and self.now >= self.stt_deadline)):
                return self.finish(True, 2 if self.config & 16 and self.vad_observed else 1)
        if self.watchdog_deadline is not None and self.now >= self.watchdog_deadline:
            return self.finish(True, 5)
        return 0

    def deadline(self):
        if not self.active or self.speaking:
            return None
        policy = None
        if self.model_ready() and (self.has_text or not self.config & 1):
            if self.speech_deadline is not None:
                policy = self.speech_deadline
                if self.config & 1 and self.stt_deadline is not None:
                    policy = max(policy, self.stt_deadline)
        present = [v for v in (policy, self.watchdog_deadline) if v is not None]
        return min(present) if present else None

    def process(self, kind, now, text="", argument=0, delivery_delay=0):
        self.now = max(self.now, now)
        now = self.now
        events = 0
        nonblank = any(ord(c) not in WHITESPACE for c in text)
        if kind in (1, 3) or kind == 5 and self.config & 4:
            self.speaking = True
            events |= self.start(kind != 3)
            if kind == 1:
                self.vad_observed = True
            self.clear_pending()
            self.touch()
        elif kind in (2, 11):
            if kind == 11 and argument <= DAY:
                self.vad_stop_duration = argument
            self.vad_observed, self.speaking = True, False
            if self.active:
                self.vad_stopped_at = now
                self.speech_deadline = sat_add(now, self.speech_timeout)
                budget = max(0, self.stt_timeout - self.vad_stop_duration - min(delivery_delay, DAY))
                safety = sat_add(now, budget)
                self.stt_safety_deadline = safety
                self.stt_deadline = now if self.finalized else safety
                self.touch()
        elif kind == 4 or kind == 6 and self.config & 4:
            self.speaking = False
            self.external_stop = kind == 6
            self.touch()
        elif kind in (7, 8) and nonblank:
            if self.config & 2:
                events |= self.start(True)
            if self.active:
                self.has_text, self.interim_pending = True, False
                self.finalized |= kind == 8
                self.touch()
                if kind == 8:
                    self.stt_deadline = now
                if not self.speaking and self.vad_stopped_at is None and self.external_stop is None:
                    self.speech_deadline = sat_add(now, self.speech_timeout)
                    self.stt_deadline = (sat_add(now, max(0, self.stt_timeout - self.vad_stop_duration))
                                         if self.config & 16 else now)
        elif kind == 9 and nonblank:
            if self.config & 2:
                events |= self.start(True)
            if self.active:
                self.finalized, self.interim_pending = False, True
                self.touch()
                if self.vad_stopped_at is not None:
                    self.stt_deadline = self.stt_safety_deadline
        elif kind == 10 and argument <= DAY:
            self.stt_timeout = argument
        return events | self.advance(now)

    def mark_model_complete(self, now):
        self.now = max(self.now, now)
        if self.active and not self.speaking:
            self.model_complete = True
            self.speech_deadline = now
        return self.advance(now)

    def reset(self):
        replacement = ReferenceController(self.speech_timeout, self.stt_timeout,
                                           self.vad_stop_duration, self.stop_timeout, self.config)
        self.__dict__.update(replacement.__dict__)

    def flags(self):
        booleans = [self.active, self.model_complete, self.vad_observed, self.speaking,
                    self.has_text, self.finalized, self.interim_pending,
                    self.vad_stopped_at is not None, self.speech_deadline is not None,
                    self.stt_deadline is not None, self.stt_safety_deadline is not None,
                    self.watchdog_deadline is not None, self.external_stop is not None,
                    self.external_stop is True]
        return sum(int(value) << i for i, value in enumerate(booleans))


class TurnControllerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("turns/controller")

    def state(self, **kwargs):
        reference = ReferenceController(**kwargs)
        state = Guarded(119)
        if kwargs:
            config = Guarded(struct.pack("<5Q", reference.speech_timeout, reference.stt_timeout,
                                         reference.vad_stop_duration, reference.stop_timeout, reference.config))
            self.assertEqual(self.module.pc_turn_init(*state.args, *config.args), 0)
            config.check(self, unchanged=True)
        else:
            self.assertEqual(self.module.pc_turn_init_default(*state.args), 0)
        self.inspect(state, reference)
        return state, reference

    def deadline(self, state):
        output = Guarded(23)
        before = state.storage.raw
        self.assertEqual(self.module.pc_turn_deadline(*state.args, *output.args), 0)
        present, value = struct.unpack("<QQ", output.bytes()[:16])
        self.assertIn(present, (0, 1))
        self.assertEqual(output.bytes()[16:], b"\xcd" * 7)
        self.assertEqual(state.storage.raw, before)
        output.check(self)
        return value if present else None

    def inspect(self, state, reference):
        words = struct.unpack("<14Q", state.bytes()[:112])
        self.assertEqual(words[:8], (MAGIC, reference.speech_timeout, reference.stt_timeout,
                                    reference.vad_stop_duration, reference.stop_timeout,
                                    reference.config, reference.now, reference.flags()))
        for index, value in enumerate((reference.vad_stopped_at, reference.speech_deadline,
                                       reference.stt_deadline, reference.stt_safety_deadline,
                                       reference.watchdog_deadline), 8):
            if value is not None:
                self.assertEqual(words[index], value)
        self.assertEqual(words[13], 0)
        self.assertEqual(state.bytes()[112:], b"\xcd" * 7)
        self.assertEqual(self.module.pc_turn_state_flags(*state.args), reference.flags())
        self.assertEqual(self.deadline(state), reference.deadline())
        state.check(self)

    def step(self, state, reference, kind, now, text="", argument=0, delivery_delay=0):
        source = Guarded(text.encode())
        expected = reference.process(kind, now, text, argument, delivery_delay)
        actual = self.module.pc_turn_process(*state.args, kind, *source.args, now, argument, delivery_delay)
        self.assertEqual(actual, expected, (kind, now, text, argument, delivery_delay))
        source.check(self, unchanged=True)
        self.inspect(state, reference)
        return actual

    def advance(self, state, reference, now):
        expected = reference.advance(now)
        actual = self.module.pc_turn_advance(*state.args, now)
        self.assertEqual(actual, expected)
        self.inspect(state, reference)
        return actual

    def mark(self, state, reference, now):
        expected = reference.mark_model_complete(now)
        actual = self.module.pc_turn_mark_model_complete(*state.args, now)
        self.assertEqual(actual, expected)
        self.inspect(state, reference)
        return actual

    def test_defaults_and_adopted_start_interruption_contract(self):
        for kind, config, expected in ((1, 11, 7), (3, 11, 1), (1, 3, 3),
                                        (5, 11, 0), (5, 15, 7)):
            state, ref = self.state(config=config)
            self.assertEqual(self.step(state, ref, kind, 0), expected)
            if expected:
                self.assertEqual(self.step(state, ref, kind, MS), 0)
                self.assertIsNone(self.deadline(state))

    def test_original_finalized_transcript_keeps_silence_floor(self):
        state, ref = self.state(stt_timeout=2000 * MS)
        self.assertEqual(self.step(state, ref, 1, 0), 7)
        self.step(state, ref, 8, 100 * MS, "hello")
        self.assertEqual(self.advance(state, ref, 5000 * MS), 0)
        self.step(state, ref, 2, 5100 * MS)
        self.assertEqual(self.deadline(state), 5700 * MS)
        self.assertEqual(self.advance(state, ref, 5699 * MS), 0)
        self.assertEqual(self.advance(state, ref, 5700 * MS), stopped())
        self.assertEqual(self.advance(state, ref, 9000 * MS), 0)

    def test_original_unfinalized_segment_waits_physical_stt_budget(self):
        state, ref = self.state(stt_timeout=2000 * MS)
        self.step(state, ref, 1, 0)
        self.step(state, ref, 7, 10 * MS, "hello")
        self.step(state, ref, 2, 100 * MS)
        self.assertEqual(self.deadline(state), 1900 * MS)
        self.assertEqual(self.advance(state, ref, 700 * MS), 0)
        self.assertEqual(self.advance(state, ref, 1899 * MS), 0)
        self.assertEqual(self.advance(state, ref, 1900 * MS), stopped())

    def test_interim_revokes_finalization_before_and_after_vad_stop(self):
        for interim_at in (30, 300):
            state, ref = self.state(stt_timeout=2000 * MS)
            self.step(state, ref, 1, 0)
            self.step(state, ref, 8, 20 * MS, "first")
            if interim_at < 100:
                self.step(state, ref, 9, interim_at * MS, "tail")
            self.step(state, ref, 2, 100 * MS)
            if interim_at > 100:
                self.step(state, ref, 9, interim_at * MS, "tail")
            self.assertEqual(self.deadline(state), 1900 * MS)
            self.assertEqual(self.advance(state, ref, 700 * MS), 0)
            self.assertEqual(self.step(state, ref, 8, 800 * MS, "tail"), stopped())

    def test_interim_and_nonfinal_tail_do_not_extend_stt_safety_deadline(self):
        state, ref = self.state(stt_timeout=2000 * MS)
        self.step(state, ref, 1, 0)
        self.step(state, ref, 8, 20 * MS, "first")
        self.step(state, ref, 2, 100 * MS)
        self.step(state, ref, 9, 200 * MS, "tail")
        self.step(state, ref, 7, 1800 * MS, "tail")
        self.assertEqual(self.deadline(state), 1900 * MS)
        self.assertEqual(self.advance(state, ref, 1900 * MS), stopped())

    def test_original_resumed_speech_invalidates_timers_and_watchdog(self):
        state, ref = self.state()
        self.step(state, ref, 1, 0)
        self.step(state, ref, 8, 10 * MS, "I think")
        self.step(state, ref, 2, 100 * MS)
        self.assertEqual(self.step(state, ref, 1, 650 * MS), 0)
        self.assertEqual(self.advance(state, ref, 10000 * MS), 0)
        self.step(state, ref, 2, 10100 * MS)
        self.assertEqual(self.advance(state, ref, 10699 * MS), 0)
        self.assertEqual(self.advance(state, ref, 10700 * MS), stopped())

    def test_vad_only_policy_ignores_late_transcripts_between_turns(self):
        state, ref = self.state(config=9, speech_timeout=0)
        self.step(state, ref, 1, 0)
        self.step(state, ref, 8, MS, "turn one")
        self.assertEqual(self.step(state, ref, 2, 10 * MS), stopped())
        self.assertEqual(self.step(state, ref, 8, 20 * MS, "late"), 0)
        self.step(state, ref, 1, 30 * MS)
        self.assertEqual(self.step(state, ref, 2, 40 * MS), 0)
        self.assertEqual(self.step(state, ref, 8, 50 * MS, "turn two"), stopped())

    def test_no_vad_inactivity_refresh_and_ignored_blank_text(self):
        state, ref = self.state()
        self.assertEqual(self.step(state, ref, 9, 0, "Hel"), 7)
        self.assertEqual(self.deadline(state), 5000 * MS)
        self.step(state, ref, 8, 10 * MS, "Hello")
        self.assertEqual(self.deadline(state), 610 * MS)
        self.step(state, ref, 7, 80 * MS, "world")
        self.assertEqual(self.deadline(state), 680 * MS)
        self.step(state, ref, 9, 100 * MS, "\u3000 \t")
        self.assertEqual(self.deadline(state), 680 * MS)
        self.assertEqual(self.advance(state, ref, 680 * MS), stopped())

    def test_watchdog_silent_empty_and_interim_only_turns(self):
        for vad in (False, True):
            state, ref = self.state()
            self.step(state, ref, 1 if vad else 9, 0, "" if vad else "partial")
            if vad:
                self.step(state, ref, 2, 100 * MS)
            deadline = (5100 if vad else 5000) * MS
            self.assertEqual(self.deadline(state), deadline)
            self.assertEqual(self.advance(state, ref, deadline - 1), 0)
            self.assertEqual(self.advance(state, ref, deadline), stopped(5))

    def test_external_adoption_proposals_and_interim_guard(self):
        for stop_kind, emit in ((4, False), (6, True)):
            state, ref = self.state(config=15)
            self.step(state, ref, 3, 0)
            self.step(state, ref, 8, 10 * MS, "hello")
            self.step(state, ref, 9, 20 * MS, "tail")
            self.assertEqual(self.step(state, ref, stop_kind, 30 * MS), 0)
            self.assertEqual(self.step(state, ref, 8, 40 * MS, "tail"), stopped(3, emit))
        state, ref = self.state()
        self.step(state, ref, 3, 0)
        self.step(state, ref, 8, MS, "hello")
        self.assertEqual(self.step(state, ref, 6, 2 * MS), 0)
        self.assertTrue(ref.speaking)

    def test_wait_disabled_default_controller_uses_speech_floor_without_stt_wait(self):
        state, ref = self.state(config=10, stt_timeout=2000 * MS)
        self.step(state, ref, 1, 0)
        self.step(state, ref, 2, 100 * MS)
        self.assertEqual(self.deadline(state), 700 * MS)
        self.assertEqual(self.advance(state, ref, 700 * MS), stopped())

    def test_model_verdict_does_not_restart_stt_wait(self):
        state, ref = self.state(stt_timeout=2000 * MS)
        self.assertEqual(self.module.pc_turn_configure_model_gate(*state.args), 0)
        ref.config |= 16
        ref.speech_timeout = 0
        self.step(state, ref, 1, 0)
        self.step(state, ref, 7, 10 * MS, "hello")
        self.assertEqual(self.mark(state, ref, 50 * MS), 0)
        self.assertFalse(ref.model_complete)
        self.step(state, ref, 2, 100 * MS)
        self.assertEqual(self.deadline(state), 5100 * MS)
        self.assertEqual(self.mark(state, ref, 400 * MS), 0)
        self.assertEqual(self.deadline(state), 1900 * MS)
        self.step(state, ref, 9, 900 * MS, "tail")
        self.assertEqual(self.deadline(state), 1900 * MS)
        self.assertEqual(self.step(state, ref, 8, 950 * MS, "tail"), stopped(2))

    def test_model_required_without_vad_uses_transcript_fallback(self):
        state, ref = self.state(config=27, stt_timeout=2000 * MS)
        self.step(state, ref, 2, 0)
        self.assertFalse(ref.active)
        self.assertEqual(self.step(state, ref, 8, 10 * MS, "text only"), 7)
        self.assertFalse(ref.vad_observed)
        self.assertEqual(self.deadline(state), 1810 * MS)
        self.assertEqual(self.advance(state, ref, 1810 * MS), stopped(1))

    def test_detailed_vad_stop_discounts_vad_and_delivery_delay(self):
        state, ref = self.state(stt_timeout=2000 * MS)
        self.step(state, ref, 1, 0)
        self.step(state, ref, 7, 10 * MS, "hello")
        self.step(state, ref, 11, 100 * MS, argument=350 * MS, delivery_delay=500 * MS)
        self.assertEqual(self.deadline(state), 1250 * MS)
        self.assertEqual(self.advance(state, ref, 1250 * MS), stopped())
        self.step(state, ref, 11, 1300 * MS, argument=DAY + 1)
        self.assertEqual(ref.vad_stop_duration, 350 * MS)
        self.step(state, ref, 10, 1400 * MS, argument=DAY + 1)
        self.assertEqual(ref.stt_timeout, 2000 * MS)

    def test_runtime_stt_metadata_applies_to_next_stop_not_existing_deadline(self):
        state, ref = self.state(stt_timeout=2000 * MS)
        self.step(state, ref, 1, 0)
        self.step(state, ref, 7, 10 * MS, "hello")
        self.step(state, ref, 2, 100 * MS)
        self.step(state, ref, 10, 200 * MS, argument=4000 * MS)
        self.assertEqual(self.deadline(state), 1900 * MS)
        self.step(state, ref, 1, 300 * MS)
        self.step(state, ref, 2, 400 * MS)
        self.assertEqual(self.deadline(state), 4200 * MS)

    def test_zero_timeouts_preserve_start_then_stop_event_order(self):
        state, ref = self.state(speech_timeout=0, stop_timeout=0)
        self.assertEqual(self.step(state, ref, 8, 0, "hello"), 7 | stopped())
        self.assertEqual(self.step(state, ref, 9, 0, "partial"), 7 | stopped(5))
        self.assertEqual(self.step(state, ref, 1, 0), 7)
        self.assertEqual(self.advance(state, ref, 10000 * MS), 0)

    def test_explicit_finish_reset_and_realtime_mode(self):
        state, ref = self.state()
        self.step(state, ref, 1, 100 * MS)
        before = state.storage.raw
        self.assertEqual(self.module.pc_turn_configure_model_gate(*state.args), ACTIVE_ERROR)
        self.assertEqual(state.storage.raw, before)
        self.assertEqual(self.module.pc_turn_finish(*state.args, False, 6), ref.finish(False, 6))
        self.inspect(state, ref)
        self.assertEqual(self.advance(state, ref, 100000 * MS), 0)
        self.assertEqual(self.module.pc_turn_finish(*state.args, True, 7), 0)
        self.assertEqual(self.module.pc_turn_reset(*state.args), 0)
        ref.reset()
        self.inspect(state, ref)
        self.assertEqual(self.module.pc_turn_apply_realtime_mode(*state.args), 0)
        ref.config &= 28
        self.inspect(state, ref)
        self.assertEqual(self.step(state, ref, 8, 0, "does not start"), 0)
        self.step(state, ref, 1, MS)
        self.step(state, ref, 2, 2 * MS)
        self.assertEqual(self.advance(state, ref, 602 * MS), stopped())

    def test_backward_time_and_saturating_deadlines(self):
        state, ref = self.state(speech_timeout=1000, stop_timeout=5000)
        self.step(state, ref, 8, U64_MAX - 10, "late")
        self.assertEqual(self.deadline(state), U64_MAX)
        self.assertEqual(self.advance(state, ref, 0), 0)
        self.assertEqual(self.advance(state, ref, U64_MAX), stopped())
        self.assertEqual(self.module.pc_turn_saturating_add(U64_MAX, 1), U64_MAX)
        self.assertEqual(self.module.pc_turn_saturating_add(U64_MAX - 4, 3), U64_MAX - 1)
        self.assertEqual(self.module.pc_turn_saturating_sub(2, 3), 0)

    def test_unicode_trim_and_strict_utf8_before_state_mutation(self):
        for cp in WHITESPACE:
            state, ref = self.state()
            self.assertEqual(self.step(state, ref, 8, MS, chr(cp)), 0)
        for cp in (0, 0x1C, 0x1D, 0x1E, 0x1F, 0x180E, 0x200B, 0xFEFF, 0x1F600):
            state, ref = self.state()
            self.assertEqual(self.step(state, ref, 8, MS, chr(cp)), 7)
        for bad in (b"\x80", b"hello\xff", b"\xc0\xaf", b"\xed\xa0\x80", b"\xf4\x90\x80\x80",
                    b"\xe2\x82", b"\xf0\x80\x80\x80"):
            state, ref = self.state()
            source = Guarded(bad)
            before = state.storage.raw
            self.assertEqual(self.module.pc_turn_process(*state.args, 8, *source.args, 100 * MS, 0, 0), UTF8_ERROR)
            self.assertEqual(state.storage.raw, before)
            source.check(self, unchanged=True)

    def test_invalid_state_config_event_and_output_preserve_bytes(self):
        state, ref = self.state()
        good = state.bytes()
        bad_states = [b"", bytes(111), bytes(119)]
        for offset, value in ((0, 0), (40, 32), (56, 16384), (104, 1)):
            bad = bytearray(good)
            struct.pack_into("<Q", bad, offset, value)
            bad_states.append(bytes(bad))
        for bad in bad_states:
            invalid, source, output = Guarded(bad), Guarded(b"hello"), Guarded(16)
            for call in (lambda: self.module.pc_turn_advance(*invalid.args, MS),
                         lambda: self.module.pc_turn_process(*invalid.args, 8, *source.args, MS, 0, 0),
                         lambda: self.module.pc_turn_finish(*invalid.args, True, 6),
                         lambda: self.module.pc_turn_reset(*invalid.args),
                         lambda: self.module.pc_turn_deadline(*invalid.args, *output.args)):
                self.assertEqual(call(), STATE_ERROR)
                invalid.check(self, unchanged=True)
            source.check(self, unchanged=True)
            output.check(self, unchanged=True)
        source = Guarded(b"")
        before = state.storage.raw
        self.assertEqual(self.module.pc_turn_process(*state.args, 12, *source.args, MS, 0, 0), ARG_ERROR)
        self.assertEqual(self.module.pc_turn_finish(*state.args, True, 0), ARG_ERROR)
        short_output = Guarded(15)
        self.assertEqual(self.module.pc_turn_deadline(*state.args, *short_output.args), CAPACITY_ERROR)
        self.assertEqual(state.storage.raw, before)
        short_output.check(self, unchanged=True)
        for raw_config in (b"", bytes(39), bytes(41), struct.pack("<5Q", 1, 2, 3, 4, 32)):
            config = Guarded(raw_config)
            self.assertEqual(self.module.pc_turn_init(*state.args, *config.args), ARG_ERROR)
            self.assertEqual(state.storage.raw, before)
            config.check(self, unchanged=True)

    def test_deterministic_random_event_traces_match_separate_field_model(self):
        rng = random.Random(0x5455524E)
        texts = ["", "  \t", "\u3000\u00a0", "hello", "partial", "世界", "\x1c", "hello\nworld"]
        for _ in range(100):
            state, ref = self.state(speech_timeout=rng.randrange(20), stt_timeout=rng.randrange(50),
                                    vad_stop_duration=rng.randrange(20), stop_timeout=rng.randrange(50),
                                    config=rng.randrange(32))
            clock = 0
            for _ in range(100):
                clock = max(0, clock + rng.randrange(-5, 15))
                choice = rng.randrange(17)
                if choice < 12:
                    self.step(state, ref, choice, clock, rng.choice(texts), rng.randrange(50), rng.randrange(30))
                elif choice == 12:
                    self.mark(state, ref, clock)
                elif choice == 13:
                    self.advance(state, ref, clock)
                elif choice == 14:
                    emit, reason = bool(rng.getrandbits(1)), rng.randrange(1, 8)
                    self.assertEqual(self.module.pc_turn_finish(*state.args, emit, reason), ref.finish(emit, reason))
                    self.inspect(state, ref)
                elif choice == 15:
                    self.assertEqual(self.module.pc_turn_reset(*state.args), 0)
                    ref.reset()
                    self.inspect(state, ref)
                else:
                    self.assertEqual(self.module.pc_turn_apply_realtime_mode(*state.args), 0)
                    ref.config &= 28
                    self.inspect(state, ref)

    def test_borrowed_abi_rejects_alias_null_and_extent_before_writes(self):
        state, ref = self.state()
        before = state.storage.raw
        aliases = (
            self.module.pc_turn_init(*state.args, state.pointer, 40),
            self.module.pc_turn_process(*state.args, 8, state.pointer + 48, 8, MS, 0, 0),
            self.module.pc_turn_deadline(*state.args, state.pointer + 8, 16),
        )
        self.assertEqual(aliases, (4 << 32,) * 3)
        self.assertEqual(self.module.pc_turn_init_default(None, 112), 2 << 32)
        self.assertEqual(self.module.pc_turn_init_default(state.pointer, 1_048_577), 1 << 32)
        self.assertEqual(self.module.pc_turn_init_default(U64_MAX - 3, 112), 3 << 32)
        self.assertEqual(state.storage.raw, before)
        for size in (0, 1, 111):
            short = Guarded(size)
            self.assertEqual(self.module.pc_turn_init_default(*short.args), CAPACITY_ERROR)
            short.check(self, unchanged=True)


if __name__ == "__main__":
    unittest.main()
