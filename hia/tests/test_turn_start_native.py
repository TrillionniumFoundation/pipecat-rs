"""Native ordered VAD/transcription/external/min-words start strategy profile."""
from __future__ import annotations

import json
from pathlib import Path
import random
import struct
import unittest

from native import load_module
from test_turns_native import Guarded, WHITESPACE, U64_MAX


STATE_ERROR, ARG_ERROR, CAPACITY_ERROR, UTF8_ERROR = range(0x80000001, 0x80000005)
ROOT = Path(__file__).resolve().parents[2]


class Model:
    def __init__(self, configurations):
        self.rows = [dict(kind=k, flags=f, threshold=n, bot=False) for k, f, n in configurations]
        self.now = 0

    def process(self, event, text, now):
        self.now = max(self.now, now)
        reset = False
        for index, row in enumerate(self.rows):
            kind, flags = row["kind"], row["flags"]
            accepted = event == 2 or event == 3 and flags & 2
            adopted = False
            trigger = False
            if kind == 1:
                trigger = event == 1
            elif kind == 2:
                trigger = bool(accepted)
            elif kind == 3:
                trigger = event in (4, 5)
                adopted = event == 4
            else:
                if event == 6:
                    row["bot"] = True
                elif event == 7:
                    row["bot"] = False
                if accepted:
                    trigger = len(text.split()) >= (row["threshold"] if row["bot"] else 1)
                    reset |= not trigger
            if trigger:
                effects = 1 if adopted else 3 | (4 if flags & 1 else 0)
                return effects | (8 if reset else 0) | ((index + 1) << 8)
        return 8 if reset else 0

    def notify_started(self, now):
        self.now = max(self.now, now)
        for row in self.rows:
            row["bot"] = False

    def reset(self):
        self.notify_started(0)
        self.now = 0

    def remove_transcription(self):
        self.rows = [row for row in self.rows if row["kind"] != 2]


class StartStrategyTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("turns/start")

    def state(self, rows=None):
        default = rows is None
        rows = [(1, 1, 0), (2, 3, 0)] if default else rows
        state = Guarded(32 + 32 * len(rows) + 13)
        config = Guarded(b"".join(struct.pack("<3Q", *row) for row in rows))
        result = (self.module.pc_start_init_default(*state.args) if default
                  else self.module.pc_start_init(*state.args, *config.args))
        self.assertEqual(result, 0)
        config.check(self, unchanged=True)
        model = Model(rows)
        self.inspect(state, model)
        return state, model

    def inspect(self, state, model):
        raw = state.bytes()
        self.assertEqual(raw[:8], b"HIASTART")
        count, now, reserved = struct.unpack_from("<3Q", raw, 8)
        self.assertEqual((count, now, reserved), (len(model.rows), model.now, 0))
        for index, row in enumerate(model.rows):
            self.assertEqual(struct.unpack_from("<4Q", raw, 32 + index * 32),
                             (row["kind"], row["flags"], row["threshold"], int(row["bot"])))
        self.assertEqual(raw[-13:], b"\xcd" * 13)
        state.check(self)
        before = state.storage.raw
        self.assertEqual(self.module.pc_start_resolves_proposals(*state.args),
                         int(any(row["kind"] == 3 for row in model.rows)))
        self.assertEqual(state.storage.raw, before)

    def step(self, state, model, event, text="", now=0):
        source = Guarded(text.encode())
        actual = self.module.pc_start_process(*state.args, event, *source.args, now)
        expected = model.process(event, text, now)
        self.assertEqual(actual, expected, (event, text, now))
        source.check(self, unchanged=True)
        self.inspect(state, model)
        return actual

    def notify(self, state, model, now=0):
        self.assertEqual(self.module.pc_start_notify_started(*state.args, now), 0)
        model.notify_started(now)
        self.inspect(state, model)

    def test_original_source_mapped_nonwake_start_fixtures(self):
        fixture = json.loads((ROOT / "rust/crates/pipecat-turns/tests/fixtures/user_strategies.json").read_text())
        self.assertEqual(fixture["source_revision"], "af9f9da9d7afddaa8811c0e0251b32566c980bdf")
        kinds = {"vad": 1, "transcription": 2, "external": 3, "min_words": 4}
        frames = {"vad_start": 1, "vad_stop": 0, "final": 2, "interim": 3,
                  "user_start": 4, "proposed_start": 5, "bot_start": 6, "bot_stop": 7}
        checked = 0
        for case in fixture["start_cases"]:
            if case["strategy"] not in kinds:
                continue
            checked += 1
            row = (kinds[case["strategy"]], 1 | (2 if case.get("use_interim") else 0), case.get("min_words", 0))
            state, model = self.state([row])
            for step in case["steps"]:
                with self.subTest(case=case["name"], step=step):
                    now = step.get("ms", 0) * 1_000_000
                    result = self.step(state, model, frames[step["frame"]], step.get("text", ""), now)
                    self.assertEqual(bool(result & 1), step["start"])
                    self.assertEqual(bool(result & 8), step.get("reset", False))
                    if step["start"]:
                        self.assertEqual(bool(result & 2), step.get("emit", True))
                        self.assertEqual(bool(result & 4), step.get("interrupt", True))
                    if step.get("notify_start"):
                        self.notify(state, model, now)
        self.assertEqual(checked, 6)

    def test_default_order_and_explicit_empty_chain(self):
        state, model = self.state()
        self.assertEqual(self.step(state, model, 1), 0x107)
        self.assertEqual(self.step(state, model, 2, "hello"), 0x207)
        self.assertEqual(self.step(state, model, 3, "partial"), 0x207)
        self.assertEqual(self.step(state, model, 4), 0)
        empty, no_rows = self.state([])
        for event in range(8):
            self.assertEqual(self.step(empty, no_rows, event, "hello", event), 0)

    def test_transcription_accepts_blank_hypotheses_and_interim_configuration(self):
        for interim in (False, True):
            state, model = self.state([(2, 1 | (2 if interim else 0), 0)])
            for text in ("", " \n\t", "\u3000", "hello"):
                self.assertEqual(self.step(state, model, 2, text), 0x107)
                self.assertEqual(self.step(state, model, 3, text), 0x107 if interim else 0)

    def test_external_adoption_suppresses_effects_and_first_trigger_wins(self):
        for flags in (0, 1):
            state, model = self.state([(3, flags, 0), (2, 3, 0), (3, 1, 0)])
            self.assertEqual(self.step(state, model, 4), 0x101)
            self.assertEqual(self.step(state, model, 5), 0x103 | (4 if flags else 0))
            self.assertEqual(self.step(state, model, 2, "hello"), 0x207)
        state, model = self.state([(2, 0, 0), (2, 3, 0)])
        self.assertEqual(self.step(state, model, 2, "hello"), 0x103)

    def test_minimum_is_per_hypothesis_and_reset_survives_later_fallback(self):
        state, model = self.state([(4, 3, 3), (2, 3, 0)])
        self.step(state, model, 6)
        for text in ("one", "two", "one two", ""):
            self.assertEqual(self.step(state, model, 2, text), 0x20F)
        self.assertEqual(self.step(state, model, 3, "one two three"), 0x107)
        self.assertEqual(self.step(state, model, 2, "one"), 0x20F)
        self.notify(state, model)
        self.assertEqual(self.step(state, model, 2, "one"), 0x107)

    def test_minimum_threshold_zero_maximum_and_silent_bot_floor(self):
        for threshold in (0, 1, 3, U64_MAX):
            state, model = self.state([(4, 3, threshold)])
            self.assertEqual(self.step(state, model, 2, ""), 8)
            self.assertEqual(self.step(state, model, 2, "word"), 0x107)
            self.step(state, model, 6)
            self.assertEqual(self.step(state, model, 2, ""), 0x107 if threshold == 0 else 8)
            self.assertEqual(self.step(state, model, 2, "one two"), 0x107 if threshold <= 2 else 8)
            self.step(state, model, 7)
            self.assertEqual(self.step(state, model, 2, "word"), 0x107)

    def test_stop_preserves_bot_state_start_notification_resets_it(self):
        state, model = self.state([(4, 1, 3), (4, 3, 2)])
        self.step(state, model, 6, now=100)
        before = state.storage.raw
        self.assertEqual(self.module.pc_start_notify_stopped(*state.args), 0)
        self.assertEqual(state.storage.raw, before)
        self.assertEqual(self.step(state, model, 2, "one", 50), 8)
        self.notify(state, model, 80)
        self.assertEqual(self.step(state, model, 2, "one", 70), 0x107)
        self.assertEqual(model.now, 100)
        self.assertEqual(self.module.pc_start_advance(*state.args, U64_MAX), 0)
        model.now = U64_MAX
        self.inspect(state, model)
        self.assertEqual(self.module.pc_start_reset(*state.args), 0)
        model.reset()
        self.inspect(state, model)

    def test_remove_transcription_compacts_order_and_keeps_bot_observations(self):
        configurations = [(2, 3, 0), (4, 3, 3), (2, 1, 0), (3, 0, 0), (4, 1, 2), (2, 3, 0)]
        state, model = self.state(configurations)
        self.step(state, model, 6, now=100)
        self.assertEqual(self.module.pc_start_remove_transcription(*state.args), 0)
        model.remove_transcription()
        self.inspect(state, model)
        self.assertEqual(self.step(state, model, 2, "one"), 8)
        self.assertEqual(self.step(state, model, 2, "one two"), 0x30F)
        self.assertEqual(self.step(state, model, 4), 0x201)
        before = state.storage.raw
        self.assertEqual(self.module.pc_start_remove_transcription(*state.args), 0)
        self.assertEqual(state.storage.raw, before)

    def test_sixty_four_entries_and_last_entry_position(self):
        state, model = self.state([(1, 0, 0)] * 63 + [(3, 1, 0)])
        self.assertEqual(self.step(state, model, 5), 0x4007)
        self.assertEqual(self.step(state, model, 1), 0x103)

    def test_unicode_word_count_matches_split_whitespace_contract(self):
        for cp in WHITESPACE | set(range(28, 32)):
            source = Guarded(("one" + chr(cp) + "two").encode())
            self.assertEqual(self.module.pc_start_word_count(*source.args), 2, hex(cp))
            source.check(self, unchanged=True)
            self.assertTrue(self.module.pc_start_whitespace(cp))
        for text, count in (("", 0), ("\u3000\u00a0\x1c", 0), ("...", 1),
                            ("\x00\u200b\ufeff", 1), ("世界 😀 e\u0301", 3),
                            ("\u180e\x1fone", 2)):
            source = Guarded(text.encode())
            self.assertEqual(self.module.pc_start_word_count(*source.args), count)
            source.check(self, unchanged=True)
        rng = random.Random(202606)
        alphabet = " ab\n\t_！？😀世界\u3000\u00a0\u2029\x1c\x1f\u200b\ufeff"
        for _ in range(500):
            text = "".join(rng.choices(alphabet, k=rng.randrange(200)))
            source = Guarded(text.encode())
            self.assertEqual(self.module.pc_start_word_count(*source.args), len(text.split()))
            source.check(self, unchanged=True)

    def test_invalid_utf8_is_rejected_before_clock_or_bot_state_changes(self):
        state, model = self.state([(4, 3, 3)])
        self.step(state, model, 6)
        before = state.storage.raw
        for bad in (b"\xff", b"\x80", b"\xc0\x80", b"\xed\xa0\x80", b"\xf4\x90\x80\x80",
                    b"\xc2", b"ok\xe2\x82"):
            source = Guarded(bad)
            self.assertEqual(self.module.pc_start_word_count(*source.args), 0xFFFFFFFF)
            self.assertEqual(self.module.pc_start_process(*state.args, 2, *source.args, 200), UTF8_ERROR)
            self.assertEqual(state.storage.raw, before)
            source.check(self, unchanged=True)

    def test_invalid_config_state_and_borrowed_arguments_are_atomic(self):
        state, model = self.state()
        before = state.storage.raw
        invalid_configs = [bytes(1), bytes(23), bytes(25), struct.pack("<3Q", 5, 1, 0),
                           struct.pack("<3Q", 0, 1, 0), struct.pack("<3Q", 1, 4, 0), bytes(24 * 65)]
        for raw in invalid_configs:
            config = Guarded(raw)
            self.assertEqual(self.module.pc_start_init(*state.args, *config.args), ARG_ERROR)
            self.assertEqual(state.storage.raw, before)
            config.check(self, unchanged=True)
        for size in (0, 31, 95):
            short = Guarded(size)
            self.assertEqual(self.module.pc_start_init_default(*short.args), CAPACITY_ERROR)
            short.check(self, unchanged=True)
        source = Guarded(b"hello")
        self.assertEqual(self.module.pc_start_process(*state.args, 8, *source.args, 100), ARG_ERROR)
        self.assertEqual(state.storage.raw, before)
        for offset, value in ((0, 0), (8, 65), (24, 1), (32, 5), (40, 4), (56, 2)):
            raw = bytearray(state.bytes())
            struct.pack_into("<Q", raw, offset, value)
            invalid = Guarded(raw)
            for call in (lambda: self.module.pc_start_process(*invalid.args, 2, *source.args, 100),
                         lambda: self.module.pc_start_reset(*invalid.args),
                         lambda: self.module.pc_start_remove_transcription(*invalid.args),
                         lambda: self.module.pc_start_resolves_proposals(*invalid.args)):
                self.assertEqual(call(), STATE_ERROR)
                invalid.check(self, unchanged=True)
        self.assertEqual(self.module.pc_start_init(*state.args, state.pointer, 24), 4 << 32)
        self.assertEqual(self.module.pc_start_process(*state.args, 2, state.pointer + 32, 4, 100), 4 << 32)
        self.assertEqual(self.module.pc_start_init_default(None, 96), 2 << 32)
        self.assertEqual(self.module.pc_start_init_default(state.pointer, 1_048_577), 1 << 32)
        self.assertEqual(state.storage.raw, before)

    def test_random_ordered_strategy_traces_match_separate_field_model(self):
        rng = random.Random(0x5354415254)
        texts = ["", "hello", "one two three", " \t", "世界\u3000word", "\x1c", "a\x1fb"]
        for _ in range(100):
            rows = [(rng.randrange(1, 5), rng.randrange(4), rng.randrange(8)) for _ in range(rng.randrange(12))]
            state, model = self.state(rows)
            clock = 0
            for _ in range(100):
                clock = max(0, clock + rng.randrange(-8, 17))
                choice = rng.randrange(13)
                if choice < 8:
                    self.step(state, model, choice, rng.choice(texts), clock)
                elif choice == 8:
                    self.notify(state, model, clock)
                elif choice == 9:
                    self.assertEqual(self.module.pc_start_notify_stopped(*state.args), 0)
                elif choice == 10:
                    self.assertEqual(self.module.pc_start_reset(*state.args), 0)
                    model.reset()
                elif choice == 11:
                    self.assertEqual(self.module.pc_start_remove_transcription(*state.args), 0)
                    model.remove_transcription()
                else:
                    self.assertEqual(self.module.pc_start_advance(*state.args, clock), 0)
                    model.now = max(model.now, clock)
                self.inspect(state, model)


if __name__ == "__main__":
    unittest.main()
