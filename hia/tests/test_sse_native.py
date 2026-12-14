"""Execute the HIA SSE decoder against observations from unchanged Rust source."""
from __future__ import annotations
import ctypes as C
import hashlib
import json
from pathlib import Path
import struct
import unittest
from native import Buffer, load_module

BAD_CONFIG, BAD_STATE, CAPACITY = 0x80000001, 0x80000002, 0x80000003
TOO_LARGE, BAD_UTF8 = 0x80000004, 0x80000005
MAX_EVENT, MAX_ABI = 262144, 1048576
ROOT = Path(__file__).resolve().parents[2]

class Decoder:
    def __init__(self, testcase, limit=4096):
        self.t = testcase
        self.lib = testcase.lib
        self.required = self.lib.pc_sse_state_bytes(limit)
        self.state = Buffer(self.required + 17, fill=0xCC)
        testcase.assertEqual(self.lib.pc_sse_init(self.state.ptr, self.state.size, limit), 0)
        testcase.assertEqual(self.state.bytes()[self.required:], b"\xcc" * 17)

    def raw_feed(self, raw):
        source, report = Buffer(raw), Buffer(25, fill=0xCC)
        result = self.lib.pc_sse_feed(self.state.ptr, self.state.size,
            source.ptr, source.size, report.ptr, report.size)
        self.t.assertEqual(source.bytes(), raw)
        self.t.assertEqual(report.bytes()[16:], b"\xcc" * 9)
        for b in (source, report, self.state): b.assert_canaries()
        self.t.assertEqual(self.state.bytes()[self.required:], b"\xcc" * 17)
        return result, struct.unpack("<IIII", report.bytes()[:16])

    def take(self, event_size, data_size):
        event, data, report = Buffer(event_size + 7, fill=0xCC), Buffer(data_size + 7, fill=0xCC), Buffer(23, fill=0xCC)
        self.t.assertEqual(self.lib.pc_sse_take(self.state.ptr, self.state.size,
            event.ptr, event.size, data.ptr, data.size, report.ptr, report.size), 0)
        present, en, dn, reserved = struct.unpack("<IIII", report.bytes()[:16])
        self.t.assertIn(present, (0, 1))
        self.t.assertEqual((en, dn, reserved), (event_size, data_size, 0))
        self.t.assertEqual(event.bytes()[en:], b"\xcc" * 7)
        self.t.assertEqual(data.bytes()[dn:], b"\xcc" * 7)
        self.t.assertEqual(report.bytes()[16:], b"\xcc" * 7)
        for b in (self.state, event, data, report): b.assert_canaries()
        return dict(event_hex=event.bytes()[:en].hex() if present else None,
                    data_hex=data.bytes()[:dn].hex())

    def feed(self, raw):
        offset, events, error = 0, [], None
        while True:
            result, report = self.raw_feed(raw[offset:])
            consumed, ready, en, dn = report
            self.t.assertLessEqual(consumed, len(raw) - offset)
            offset += consumed
            if result in (TOO_LARGE, BAD_UTF8):
                self.t.assertEqual(ready, 0)
                # The original Rust feed returns Err rather than its local Vec.
                # A batch adapter must withhold and discard this call's events.
                events = []
                error = "limit" if result == TOO_LARGE else "utf8"
                break
            self.t.assertIn(result, (0, 1))
            self.t.assertEqual(ready, result)
            if result == 0:
                self.t.assertEqual(offset, len(raw))
                self.t.assertEqual((en, dn), (0, 0))
                break
            events.append(self.take(en, dn))
            if offset == len(raw): break
            self.t.assertGreater(consumed, 0)
        pending = self.lib.pc_sse_pending(self.state.ptr, self.state.size)
        self.t.assertIn(pending, (0, 1))
        return dict(events=events, error=error, pending=bool(pending))

class SseNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module("services/sse")
        cls.fixture = json.loads((ROOT / "hia/tests/data/sse_original.json").read_text())

    def test_original_rust_observations_at_arbitrary_byte_splits(self):
        self.assertEqual(self.fixture["schema"], "pipecat.hia.sse-original.v1")
        self.assertTrue(self.fixture["unchanged_original_decoder"])
        for path, expected in self.fixture["source_sha256"].items():
            self.assertEqual(hashlib.sha256((ROOT / path).read_bytes()).hexdigest(), expected, path)
        self.assertEqual(self.fixture["case_count"], len(self.fixture["cases"]))
        for index, row in enumerate(self.fixture["cases"]):
            with self.subTest(case=index, limit=row["max_bytes"]):
                decoder = Decoder(self, row["max_bytes"])
                observed = []
                for chunk in row["chunks_hex"]:
                    result = decoder.feed(bytes.fromhex(chunk))
                    observed.append(result)
                    if result["error"] is not None: break
                self.assertEqual(observed, row["feeds"])

    def test_backpressure_preserves_ready_event_and_input_cursor(self):
        decoder = Decoder(self, 128)
        raw = b"event: response\r\ndata: first\r\n\r\ndata: second\r\n\r\n"
        result, report = decoder.raw_feed(raw)
        self.assertEqual(result, 1)
        consumed, ready, en, dn = report
        self.assertEqual((ready, en, dn), (1, 8, 5))
        before = decoder.state.bytes()
        result, held = decoder.raw_feed(raw[consumed:])
        self.assertEqual((result, held), (1, (0, 1, 8, 5)))
        self.assertEqual(decoder.state.bytes(), before)
        self.assertEqual(self.lib.pc_sse_pending(decoder.state.ptr, decoder.state.size), 0)
        for capacities in ((7, 5, 16), (8, 4, 16), (8, 5, 15), (0, 0, 0)):
            buffers = [Buffer(n, fill=0xCC) for n in capacities]
            event, data, metadata = buffers
            self.assertEqual(self.lib.pc_sse_take(decoder.state.ptr, decoder.state.size,
                event.ptr, event.size, data.ptr, data.size, metadata.ptr, metadata.size), CAPACITY)
            self.assertEqual(decoder.state.bytes(), before)
            for b in buffers:
                self.assertEqual(b.bytes(), b"\xcc" * b.size); b.assert_canaries()
        self.assertEqual(decoder.take(en, dn), dict(event_hex=b"response".hex(), data_hex=b"first".hex()))
        result = decoder.feed(raw[consumed:])
        self.assertEqual(result, dict(events=[dict(event_hex=None, data_hex=b"second".hex())],
                                      error=None, pending=False))

    def test_empty_data_event_presence_and_eof_are_distinct(self):
        for raw, event in ((b"data\n\n", None), (b"event:\ndata\n\n", "")):
            d = Decoder(self)
            result = d.feed(raw)
            self.assertEqual(result["events"], [dict(event_hex=event, data_hex="")])
            self.assertFalse(result["pending"])
        for raw, pending in ((b"", False), (b"event:x\n", False), (b":ignored\n", False),
                             (b"event:x", True), (b"data:x\n", True), (b"data:\xf0\x9f", True)):
            d = Decoder(self)
            self.assertEqual(d.feed(raw)["pending"], pending)
            self.assertEqual(d.feed(b"")["pending"], pending)

    def test_limit_is_per_event_and_counts_comments_and_bom(self):
        d = Decoder(self, 4)
        result = d.feed(b"data\n\n" * 1000)
        self.assertEqual(len(result["events"]), 1000)
        self.assertIsNone(result["error"])
        for limit, raw, error in ((4, b"data\n\n", None), (3, b"data\n\n", "limit"),
                (7, b"\xef\xbb\xbfdata\n\n", None), (6, b"\xef\xbb\xbfdata\n\n", "limit"),
                (5, b":x\ndata\n\n", "limit"), (6, b":x\ndata\n\n", None)):
            with self.subTest(limit=limit, raw=raw):
                self.assertEqual(Decoder(self, limit).feed(raw)["error"], error)

    def test_invalid_utf8_waits_for_line_boundary_and_error_is_terminal(self):
        d = Decoder(self, 64)
        self.assertEqual(d.feed(b"data: \xf0\x9f")["error"], None)
        first = d.feed(b"\n")
        self.assertEqual(first, dict(events=[], error="utf8", pending=False))
        before = d.state.bytes()
        result, report = d.raw_feed(b"data: ignored\n\n")
        self.assertEqual((result, report), (BAD_UTF8, (0, 0, 0, 0)))
        self.assertEqual(d.state.bytes(), before)
        d2 = Decoder(self, 4)
        self.assertEqual(d2.feed(b"data:")["error"], "limit")
        before = d2.state.bytes()
        result, report = d2.raw_feed(b"\n\n")
        self.assertEqual((result, report), (TOO_LARGE, (0, 0, 0, 0)))
        self.assertEqual(d2.state.bytes(), before)

    def test_maximum_profile_and_exact_capacity(self):
        for limit in (0, 1, 4, 4096, MAX_EVENT):
            required = 64 + 3 * (limit + 1)
            self.assertEqual(self.lib.pc_sse_state_bytes(limit), required)
            state = Buffer(required, fill=0xCC)
            self.assertEqual(self.lib.pc_sse_init(state.ptr, state.size, limit), 0)
            self.assertEqual(self.lib.pc_sse_pending(state.ptr, state.size), 0)
            state.assert_canaries()
        d = Decoder(self, MAX_EVENT)
        raw = b"data:" + b"x" * (MAX_EVENT - 5) + b"\n\n"
        result = d.feed(raw)
        self.assertEqual(result["events"], [dict(event_hex=None, data_hex=(b"x" * (MAX_EVENT - 5)).hex())])
        self.assertIsNone(result["error"])
        # Newlines do not consume the non-newline event budget.
        d0 = Decoder(self, 0)
        self.assertEqual(d0.feed(b"\n" * MAX_ABI), dict(events=[], error=None, pending=False))

    def test_init_rejections_and_short_reports_are_atomic(self):
        for limit in (MAX_EVENT + 1, 0xFFFFFFFF):
            state = Buffer(100, fill=0xCC)
            self.assertEqual(self.lib.pc_sse_state_bytes(limit), 0)
            self.assertEqual(self.lib.pc_sse_init(state.ptr, state.size, limit), BAD_CONFIG)
            self.assertEqual(state.bytes(), b"\xcc" * state.size)
        for size in (0, 1, 63, 66, 100):
            state = Buffer(size, fill=0xCC)
            self.assertEqual(self.lib.pc_sse_init(state.ptr, state.size, 16), CAPACITY)
            self.assertEqual(state.bytes(), b"\xcc" * state.size)
        d = Decoder(self)
        before = d.state.bytes()
        source = Buffer(b"data:x\n\n")
        for size in range(16):
            report = Buffer(size, fill=0xCC)
            self.assertEqual(self.lib.pc_sse_feed(d.state.ptr, d.state.size,
                source.ptr, source.size, report.ptr, report.size), CAPACITY)
            self.assertEqual(d.state.bytes(), before)
            self.assertEqual(report.bytes(), b"\xcc" * size)
            report.assert_canaries()

    def test_corrupt_state_rejected_before_writes(self):
        d = Decoder(self, 32)
        baseline = d.state.bytes()
        edits = [(0, 0), (4, 2), (8, MAX_EVENT + 1), (12, 0), (16, 33), (20, 33),
                 (24, 34), (28, 34), (32, 2), (36, 2), (40, 2), (44, 2), (48, 2),
                 (52, 3), (56, 1), (60, 1), (24, 1), (20, 1), (32, 1), (48, 1)]
        source = Buffer(b"data:x\n\n")
        for offset, value in edits:
            with self.subTest(offset=offset, value=value):
                state = Buffer(baseline)
                C.memmove(state.ptr.value + offset, struct.pack("<I", value), 4)
                before = state.bytes()
                report = Buffer(16, fill=0xCC)
                self.assertEqual(self.lib.pc_sse_feed(state.ptr, state.size,
                    source.ptr, source.size, report.ptr, report.size), BAD_STATE)
                self.assertEqual(self.lib.pc_sse_pending(state.ptr, state.size), BAD_STATE)
                self.assertEqual(state.bytes(), before)
                self.assertEqual(report.bytes(), b"\xcc" * 16)
                state.assert_canaries();report.assert_canaries()

    def test_borrowed_abi_range_null_overflow_and_alias_guards(self):
        d = Decoder(self)
        source, report = Buffer(b"data:x\n\n"), Buffer(16, fill=0xCC)
        before = d.state.bytes()
        cases = [
            ((d.state.ptr, d.state.size, source.ptr, MAX_ABI + 1, report.ptr, report.size), 1),
            ((None, 1, source.ptr, source.size, report.ptr, report.size), 2),
            ((C.c_void_p((1 << 64) - 8), 64, source.ptr, source.size, report.ptr, report.size), 3),
            ((d.state.ptr, d.state.size, source.ptr, source.size, d.state.ptr, 16), 4),
            ((d.state.ptr, d.state.size, d.state.ptr, 1, report.ptr, report.size), 4),
        ]
        for args, abi in cases:
            self.assertEqual(self.lib.pc_sse_feed(*args), abi << 32)
            self.assertEqual(d.state.bytes(), before)
            self.assertEqual(report.bytes(), b"\xcc" * 16)
        for b in (d.state, source, report): b.assert_canaries()

if __name__ == "__main__":
    unittest.main()
