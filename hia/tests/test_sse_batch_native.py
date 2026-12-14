"""Exercise one HIA batch call per network chunk, including atomic publication.

Python only provides buffers and decodes the committed record ABI. The input
loop, event collection, capacity decision and publication all execute in HIA.
"""
from __future__ import annotations

import ctypes as C
import hashlib
import json
from pathlib import Path
import random
import struct
import unittest

from native import Buffer, load_module


BAD_CONFIG, BAD_STATE, CAPACITY = 0x80000001, 0x80000002, 0x80000003
TOO_LARGE, BAD_UTF8, BATCH_LIMIT = 0x80000004, 0x80000005, 0x80000006
MAX_EVENT, MAX_ABI = 262144, 1048576
ROOT = Path(__file__).resolve().parents[2]


def event(name, data):
    return {"event_hex": None if name is None else name.hex(), "data_hex": data.hex()}


def packed(events):
    result = bytearray()
    for row in events:
        name = b"" if row["event_hex"] is None else bytes.fromhex(row["event_hex"])
        data = bytes.fromhex(row["data_hex"])
        result += struct.pack("<IIII", 16 + len(name) + len(data),
                              int(row["event_hex"] is not None), len(name), len(data))
        result += name + data
    return bytes(result)


class Decoder:
    def __init__(self, testcase, limit=4096):
        self.t, self.lib, self.limit = testcase, testcase.lib, limit
        self.required = self.lib.pc_sse_batch_state_bytes(limit)
        self.state = Buffer(self.required + 17, fill=0xCC)
        self.trial = Buffer(self.required + 19, fill=0xCC)
        testcase.assertEqual(self.lib.pc_sse_batch_init(self.state.ptr, self.state.size, limit), 0)
        testcase.assertEqual(self.state.bytes()[self.required:], b"\xcc" * 17)

    def raw(self, data, *, stage_size=None, output_size=None):
        default = min(MAX_ABI, 4 * len(data) + 2 * self.limit + 64)
        source = Buffer(data)
        stage = Buffer(default if stage_size is None else stage_size, fill=0xCC)
        output = Buffer(default if output_size is None else output_size, fill=0xCC)
        report = Buffer(43, fill=0xCC)
        # Exactly one production entrypoint call for this supplied network chunk.
        result = self.lib.pc_sse_batch_feed(
            self.state.ptr, self.state.size, source.ptr, source.size,
            self.trial.ptr, self.trial.size, stage.ptr, stage.size,
            output.ptr, output.size, report.ptr, report.size)
        self.t.assertEqual(source.bytes(), data)
        self.t.assertEqual(self.state.bytes()[self.required:], b"\xcc" * 17)
        self.t.assertEqual(self.trial.bytes()[self.required:], b"\xcc" * 19)
        self.t.assertEqual(report.bytes()[32:], b"\xcc" * 11)
        for buffer in (self.state, self.trial, source, stage, output, report):
            buffer.assert_canaries()
        metadata = struct.unpack("<8I", report.bytes()[:32])
        self.t.assertEqual(metadata[7], 0)
        self.t.assertIn(metadata[4], (0, 1))
        self.t.assertEqual(self.lib.pc_sse_batch_pending(self.state.ptr, self.state.size), metadata[4])
        if result == 0:
            self.t.assertEqual(metadata[0], len(data))
            self.t.assertEqual(metadata[2], metadata[3])
            self.t.assertEqual(metadata[5:], (0, len(data), 0))
            self.t.assertEqual(output.bytes()[metadata[2]:], b"\xcc" * (output.size - metadata[2]))
            self.t.assertEqual(stage.bytes()[metadata[2]:], b"\xcc" * (stage.size - metadata[2]))
            self.t.assertEqual(output.bytes()[:metadata[2]], stage.bytes()[:metadata[2]])
        else:
            self.t.assertEqual(metadata[1:3], (0, 0))
            self.t.assertEqual(output.bytes(), b"\xcc" * output.size)
        return result, metadata, output, stage

    def observation(self, data):
        result, report, output, _ = self.raw(data)
        self.t.assertIn(result, (0, TOO_LARGE, BAD_UTF8))
        offset, events = 0, []
        # This walks already committed ABI records, never the SSE input.
        for _ in range(report[1]):
            length, present, en, dn = struct.unpack_from("<IIII", output.bytes(), offset)
            self.t.assertIn(present, (0, 1))
            self.t.assertEqual(length, 16 + en + dn)
            self.t.assertLessEqual(offset + length, report[2])
            start = offset + 16
            events.append(event(output.bytes()[start:start + en] if present else None,
                                output.bytes()[start + en:start + en + dn]))
            offset += length
        self.t.assertEqual(offset, report[2])
        return {"events": events,
                "error": None if result == 0 else ("limit" if result == TOO_LARGE else "utf8"),
                "pending": bool(report[4])}


class SseBatchNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("services/sse_batch")

    def test_original_rust_2015_cases_use_one_native_call_per_chunk(self):
        fixture = json.loads((ROOT / "hia/tests/data/sse_original.json").read_text())
        self.assertEqual(fixture["schema"], "pipecat.hia.sse-original.v1")
        self.assertTrue(fixture["unchanged_original_decoder"])
        self.assertEqual(fixture["case_count"], 2015)
        self.assertEqual(fixture["case_count"], len(fixture["cases"]))
        for path, digest in fixture["source_sha256"].items():
            self.assertEqual(hashlib.sha256((ROOT / path).read_bytes()).hexdigest(), digest, path)
        for index, row in enumerate(fixture["cases"]):
            with self.subTest(case=index, limit=row["max_bytes"]):
                decoder = Decoder(self, row["max_bytes"])
                observed = []
                for chunk in row["chunks_hex"]:
                    value = decoder.observation(bytes.fromhex(chunk))
                    observed.append(value)
                    if value["error"] is not None:
                        break
                self.assertEqual(observed, row["feeds"])

    def test_later_utf8_or_limit_error_discards_whole_current_batch(self):
        cases = [
            (64, b"data:first\n\ndata:\xff\n\n", BAD_UTF8, 0),
            (8, b"data:x\n\ndata:xxxx\n\n", TOO_LARGE, 1),
            (64, b"data:first\n\ndata:tail\n\xff\n", BAD_UTF8, 1),
        ]
        for limit, raw, code, pending in cases:
            with self.subTest(code=code, pending=pending):
                decoder = Decoder(self, limit)
                result, report, output, stage = decoder.raw(raw)
                self.assertEqual(result, code)
                self.assertEqual(report[1:4], (0, 0, 0))
                self.assertEqual(report[4:6], (pending, 1 if code == TOO_LARGE else 2))
                self.assertGreater(report[0], raw.index(b"\n\n") + 2)
                self.assertEqual(report[6], report[0])
                self.assertNotEqual(stage.bytes()[:16], b"\xcc" * 16)
                before = decoder.state.bytes()
                again, held, _, _ = decoder.raw(b"data:ignored\n\n", stage_size=0, output_size=0)
                self.assertEqual(again, code)
                self.assertEqual(held, (0, 0, 0, 0, pending, 1 if code == TOO_LARGE else 2, 0, 0))
                self.assertEqual(decoder.state.bytes(), before)
                self.assertEqual(self.lib.pc_sse_batch_init(decoder.state.ptr, decoder.state.size, limit), 0)
                self.assertEqual(decoder.observation(b"data\n\n"),
                                 dict(events=[event(None, b"")], error=None, pending=False))

    def test_later_protocol_error_wins_over_too_small_staging(self):
        decoder = Decoder(self, 64)
        result, report, _, stage = decoder.raw(b"data:first\n\ndata:\xff\n", stage_size=0, output_size=0)
        self.assertEqual(result, BAD_UTF8)
        self.assertEqual(report[1:4], (0, 0, 0))
        self.assertEqual(report[5], 2)
        self.assertEqual(stage.size, 0)

    def test_capacity_is_atomic_and_exact_retry_preserves_partial_input_state(self):
        chunk = b"fix\r\n\r\ndata:second\n\n"
        wanted = [event(b"alpha", b"prefix"), event(None, b"second")]
        encoded = packed(wanted)
        for stage_size, output_size in ((len(encoded) - 1, len(encoded)),
                                        (len(encoded), len(encoded) - 1),
                                        (0, 0), (16, len(encoded))):
            with self.subTest(stage=stage_size, output=output_size):
                decoder = Decoder(self, 64)
                self.assertEqual(decoder.observation(b"event:alpha\ndata:pre"),
                                 dict(events=[], error=None, pending=True))
                before = decoder.state.bytes()
                result, report, _, _ = decoder.raw(chunk, stage_size=stage_size, output_size=output_size)
                self.assertEqual(result, CAPACITY)
                self.assertEqual(report, (0, 0, 0, len(encoded), 1, 0, len(chunk), 0))
                self.assertEqual(decoder.state.bytes(), before)
                result, report, output, _ = decoder.raw(chunk, stage_size=len(encoded), output_size=len(encoded))
                self.assertEqual(result, 0)
                self.assertEqual(report, (len(chunk), 2, len(encoded), len(encoded), 0, 0, len(chunk), 0))
                self.assertEqual(output.bytes(), encoded)

    def test_batch_at_one_mib_packed_limit_commits_every_event(self):
        decoder = Decoder(self, 4)
        raw = b"data\n\n" * (MAX_ABI // 16)
        result, report, output, _ = decoder.raw(raw, stage_size=MAX_ABI, output_size=MAX_ABI)
        self.assertEqual(result, 0)
        self.assertEqual(report, (len(raw), MAX_ABI // 16, MAX_ABI, MAX_ABI, 0, 0, len(raw), 0))
        self.assertEqual(output.bytes(), struct.pack("<4I", 16, 0, 0, 0) * (MAX_ABI // 16))

    def test_batch_over_one_mib_is_explicit_atomic_profile_rejection(self):
        decoder = Decoder(self, 4)
        raw = b"data\n\n" * (MAX_ABI // 16 + 1)
        before = decoder.state.bytes()
        result, report, _, _ = decoder.raw(raw, stage_size=MAX_ABI, output_size=MAX_ABI)
        self.assertEqual(result, BATCH_LIMIT)
        self.assertEqual(report, (0, 0, 0, MAX_ABI + 16, 0, 0, len(raw), 0))
        self.assertEqual(decoder.state.bytes(), before)
        self.assertEqual(decoder.observation(b"data\n\n"),
                         dict(events=[event(None, b"")], error=None, pending=False))

    def test_utf8_error_after_profile_limit_still_latches_protocol_error(self):
        decoder = Decoder(self, 8)
        raw = b"data\n\n" * (MAX_ABI // 16 + 1) + b"data:\xff\n"
        result, report, _, _ = decoder.raw(raw, stage_size=0, output_size=0)
        self.assertEqual(result, BAD_UTF8)
        self.assertEqual(report, (len(raw), 0, 0, 0, 0, 2, len(raw), 0))

    def test_event_presence_empty_data_multiline_and_crlf_arbitrary_splits(self):
        raw = (b"\xef\xbb\xbfevent:\r\ndata\r\n\r\n"
               b"event:discarded\nevent:\xe2\x82\xac\rdata:one\rdata:\xf0\x9f\x98\x80\r\r\n"
               b":comment\nunknown:x\nevent:alone\n\ndata:last\n\n")
        expected = [event(b"", b""), event("\u20ac".encode(), "one\n\U0001f600".encode()), event(None, b"last")]
        splits = [[raw[:i], b"", raw[i:]] for i in range(len(raw) + 1)]
        rng = random.Random(78031)
        for _ in range(40):
            cuts = sorted({0, len(raw)} | {rng.randrange(len(raw) + 1) for _ in range(20)})
            splits.append([raw[a:b] for a, b in zip(cuts, cuts[1:])])
        for index, chunks in enumerate(splits):
            with self.subTest(partition=index):
                decoder, observed = Decoder(self), []
                for chunk in chunks:
                    got = decoder.observation(chunk)
                    self.assertIsNone(got["error"])
                    observed.extend(got["events"])
                self.assertEqual(observed, expected)
                self.assertFalse(got["pending"])

    def test_previous_call_events_remain_published_when_next_call_fails(self):
        decoder = Decoder(self, 64)
        result, report, previous, _ = decoder.raw(b"data:committed\n\ndata:\xf0\x9f")
        self.assertEqual((result, report[1], report[4]), (0, 1, 1))
        before = previous.bytes()
        self.assertEqual(before[:report[2]], packed([event(None, b"committed")]))
        failed, report, _, _ = decoder.raw(b"\n")
        self.assertEqual(failed, BAD_UTF8)
        self.assertEqual(report, (1, 0, 0, 0, 0, 2, 1, 0))
        self.assertEqual(previous.bytes(), before)
        previous.assert_canaries()

    def test_empty_chunks_and_eof_do_not_flush_unfinished_event(self):
        for raw, pending in ((b"", False), (b"event:x\n", False), (b":comment\n", False),
                             (b"event:x", True), (b"data:x\n", True), (b"data:\xf0\x9f", True)):
            with self.subTest(raw=raw):
                decoder = Decoder(self)
                self.assertEqual(decoder.observation(raw), dict(events=[], error=None, pending=pending))
                before = decoder.state.bytes()
                result, report, _, _ = decoder.raw(b"", stage_size=0, output_size=0)
                self.assertEqual((result, report), (0, (0, 0, 0, 0, int(pending), 0, 0, 0)))
                self.assertEqual(decoder.state.bytes(), before)

    def test_zero_budget_full_abi_newlines_and_maximum_event(self):
        decoder = Decoder(self, 0)
        raw = b"\n" * MAX_ABI
        result, report, _, _ = decoder.raw(raw, stage_size=0, output_size=0)
        self.assertEqual((result, report), (0, (MAX_ABI, 0, 0, 0, 0, 0, MAX_ABI, 0)))
        self.assertEqual(decoder.observation(b"x")["error"], "limit")
        decoder = Decoder(self, MAX_EVENT)
        data = b"x" * (MAX_EVENT - 5)
        raw = b"data:" + data + b"\n\n"
        result, report, output, _ = decoder.raw(raw, stage_size=len(data) + 16, output_size=len(data) + 16)
        self.assertEqual(result, 0)
        self.assertEqual(report[1], 1)
        self.assertEqual(output.bytes(), packed([event(None, data)]))

    def test_preflight_short_trial_report_and_invalid_state_do_not_write(self):
        decoder = Decoder(self, 16)
        raw = Buffer(b"data:x\n\n")
        for trial_size, report_size in ((decoder.required - 1, 32), (0, 32),
                                        (decoder.required, 0), (decoder.required, 31)):
            trial, stage, output, report = [Buffer(n, fill=0xCC) for n in (trial_size, 64, 64, report_size)]
            before = decoder.state.bytes()
            result = self.lib.pc_sse_batch_feed(decoder.state.ptr, decoder.state.size,
                raw.ptr, raw.size, trial.ptr, trial.size, stage.ptr, stage.size,
                output.ptr, output.size, report.ptr, report.size)
            self.assertEqual(result, CAPACITY)
            self.assertEqual(decoder.state.bytes(), before)
            for buffer in (trial, stage, output, report):
                self.assertEqual(buffer.bytes(), b"\xcc" * buffer.size)
                buffer.assert_canaries()
        base = decoder.state.bytes()
        for offset, value in ((0, 0), (4, 2), (8, MAX_EVENT + 1), (12, 0), (16, 17),
                              (20, 1), (24, 1), (28, 18), (32, 1), (36, 2), (40, 2),
                              (44, 2), (48, 2), (52, 3), (56, 1), (60, 1)):
            state = Buffer(base)
            C.memmove(state.ptr.value + offset, struct.pack("<I", value), 4)
            trial, stage, output, report = [Buffer(n, fill=0xCC) for n in (decoder.required, 64, 64, 32)]
            before = state.bytes()
            result = self.lib.pc_sse_batch_feed(state.ptr, state.size, raw.ptr, raw.size,
                trial.ptr, trial.size, stage.ptr, stage.size, output.ptr, output.size, report.ptr, report.size)
            self.assertEqual(result, BAD_STATE, (offset, value))
            self.assertEqual(state.bytes(), before)
            for buffer in (trial, stage, output, report):
                self.assertEqual(buffer.bytes(), b"\xcc" * buffer.size)
                buffer.assert_canaries()
            state.assert_canaries()

    def test_low_level_pull_ready_state_is_rejected_without_losing_event(self):
        low_level = load_module("services/sse")
        decoder = Decoder(self, 64)
        source, low_report = Buffer(b"data:held\n\n"), Buffer(16)
        self.assertEqual(low_level.pc_sse_feed(decoder.state.ptr, decoder.state.size,
            source.ptr, source.size, low_report.ptr, low_report.size), 1)
        before = decoder.state.bytes()
        trial, stage, output, report = [Buffer(n, fill=0xCC) for n in (decoder.required, 64, 64, 32)]
        result = self.lib.pc_sse_batch_feed(decoder.state.ptr, decoder.state.size,
            None, 0, trial.ptr, trial.size, stage.ptr, stage.size,
            output.ptr, output.size, report.ptr, report.size)
        self.assertEqual(result, BAD_STATE)
        self.assertEqual(decoder.state.bytes(), before)
        for buffer in (trial, stage, output, report):
            self.assertEqual(buffer.bytes(), b"\xcc" * buffer.size)
            buffer.assert_canaries()

    def test_init_budget_and_exact_state_capacity(self):
        for limit in (0, 1, 4, 4096, MAX_EVENT):
            size = 64 + 3 * (limit + 1)
            self.assertEqual(self.lib.pc_sse_batch_state_bytes(limit), size)
            state = Buffer(size, fill=0xCC)
            self.assertEqual(self.lib.pc_sse_batch_init(state.ptr, state.size, limit), 0)
            self.assertEqual(self.lib.pc_sse_batch_pending(state.ptr, state.size), 0)
            state.assert_canaries()
            short = Buffer(size - 1, fill=0xCC)
            self.assertEqual(self.lib.pc_sse_batch_init(short.ptr, short.size, limit), CAPACITY)
            self.assertEqual(short.bytes(), b"\xcc" * short.size)
            short.assert_canaries()
        for limit in (MAX_EVENT + 1, 0xFFFFFFFF):
            state = Buffer(100, fill=0xCC)
            self.assertEqual(self.lib.pc_sse_batch_state_bytes(limit), 0)
            self.assertEqual(self.lib.pc_sse_batch_init(state.ptr, state.size, limit), BAD_CONFIG)
            self.assertEqual(state.bytes(), b"\xcc" * state.size)

    def test_borrowed_abi_alias_null_extent_and_address_overflow(self):
        decoder = Decoder(self, 64)
        source, stage, output, report = Buffer(b"data:x\n\n"), Buffer(64, fill=0xCC), Buffer(64, fill=0xCC), Buffer(32, fill=0xCC)
        args = [decoder.state.ptr, decoder.state.size, source.ptr, source.size,
                decoder.trial.ptr, decoder.trial.size, stage.ptr, stage.size,
                output.ptr, output.size, report.ptr, report.size]
        cases = [({3: MAX_ABI + 1}, 1), ({5: MAX_ABI + 1}, 1),
                 ({0: None, 1: 1}, 2), ({8: None, 9: 1}, 2),
                 ({10: C.c_void_p((1 << 64) - 8), 11: 32}, 3),
                 ({4: decoder.state.ptr, 5: decoder.state.size}, 4),
                 ({8: source.ptr, 9: source.size}, 4),
                 ({8: stage.ptr, 9: stage.size}, 4),
                 ({10: output.ptr, 11: 32}, 4)]
        saved = [buffer.bytes() for buffer in (decoder.state, decoder.trial, source, stage, output, report)]
        for changes, code in cases:
            with self.subTest(changes=changes, abi=code):
                call_args = args[:]
                for index, value in changes.items():
                    call_args[index] = value
                self.assertEqual(self.lib.pc_sse_batch_feed(*call_args), code << 32)
                for buffer, before in zip((decoder.state, decoder.trial, source, stage, output, report), saved):
                    self.assertEqual(buffer.bytes(), before)
                    buffer.assert_canaries()
        # Empty borrowed buffers may use null pointers and need no output storage.
        self.assertEqual(self.lib.pc_sse_batch_feed(decoder.state.ptr, decoder.state.size,
            None, 0, decoder.trial.ptr, decoder.trial.size, None, 0, None, 0, report.ptr, report.size), 0)
        self.assertEqual(struct.unpack("<8I", report.bytes()), (0,) * 8)


if __name__ == "__main__":
    unittest.main()
