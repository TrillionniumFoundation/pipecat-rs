"""RTVI PCM audio messages and client IDs executed in composed HIA."""
import argparse
import base64
import ctypes as C
import json
import os
from pathlib import Path
import random
import struct
import unittest
from native import Buffer, load_module

INVALID, SMALL, STATE, EXHAUSTED, LIMIT = (0x80000000 + n for n in range(1, 6))
MAX = 1 << 20


def reference(pcm, rate, channels, ident):
    value = dict(label='rtvi-ai', type='raw-audio', id=str(ident),
                 data=dict(base64Audio=base64.b64encode(pcm).decode(),
                           numChannels=channels, sampleRate=rate))
    return json.dumps(value, separators=(',', ':'), ensure_ascii=False).encode()


class RtviAudioNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/rtvi_audio')
        cls.original, cls.original_calls = None, 0
        if os.environ.get('PIPECAT_RTVI_AUDIO_ORACLE'):
            cls.original = C.CDLL(os.environ['PIPECAT_RTVI_AUDIO_ORACLE'])
            lib = cls.original
            lib.pc_rtvi_audio_original.argtypes = [C.c_void_p, C.c_uint64, C.c_uint32,
                                                   C.c_uint32, C.c_uint64, C.c_void_p, C.c_uint64]
            lib.pc_rtvi_audio_original.restype = C.c_uint64
            lib.pc_rtvi_original_client_new.restype = C.c_void_p
            lib.pc_rtvi_original_client_free.argtypes = [C.c_void_p]
            lib.pc_rtvi_original_client_free.restype = None
            lib.pc_rtvi_original_client_encode.argtypes = [C.c_void_p, C.c_void_p, C.c_uint64,
                                                           C.c_uint32, C.c_uint32, C.c_void_p, C.c_uint64]
            lib.pc_rtvi_original_client_encode.restype = C.c_uint64

    def state(self):
        result = Buffer(24, fill=0xCC)
        self.assertEqual(self.lib.pc_rtvi_client_init(result.ptr, result.size), 0)
        self.assertEqual(result.bytes(), b'HIARTVI1' + bytes(8) + b'\xcc' * 8)
        return result

    def encode(self, pcm, rate, channels, ident=0, capacity=None, state=None, original_client=None):
        before = state.bytes() if state else None
        if state:
            ident = struct.unpack('<Q', before[8:16])[0] + 1
        valid = 0 < rate <= 0xFFFFFFFF and 0 < channels <= 65535 and len(pcm) % (2 * channels) == 0
        expected = reference(pcm, rate, channels, ident) if valid else b''
        capacity = capacity if capacity is not None else min(MAX, max(16, len(expected) + 7))
        source, out = Buffer(pcm), Buffer(capacity, fill=0xCC)
        if state is None:
            result = self.lib.pc_rtvi_raw_audio_encode(source.ptr, source.size, rate, channels,
                                                       ident, out.ptr, out.size)
            size = self.lib.pc_rtvi_raw_audio_len(source.ptr, source.size, rate, channels, ident)
            self.assertEqual(size, len(expected) if valid else INVALID)
        else:
            result = self.lib.pc_rtvi_client_encode_audio(state.ptr, state.size, source.ptr,
                                                          source.size, rate, channels, out.ptr, out.size)
        self.assertEqual(result >> 32, 0)
        source.assert_canaries(); out.assert_canaries()
        self.assertEqual(source.bytes(), pcm)
        if self.original and (state is None or original_client is not None and result != SMALL):
            original_out = Buffer(capacity, fill=0xCC)
            if state is None:
                actual = self.original.pc_rtvi_audio_original(source.ptr, source.size, rate, channels,
                                                              ident, original_out.ptr, original_out.size)
            else:
                actual = self.original.pc_rtvi_original_client_encode(
                    original_client, source.ptr, source.size, rate, channels,
                    original_out.ptr, original_out.size)
            self.assertEqual(result, actual)
            self.assertEqual(out.bytes(), original_out.bytes())
            original_out.assert_canaries()
            type(self).original_calls += 1
        if result & 0x80000000:
            self.assertEqual(out.bytes(), b'\xcc' * capacity)
            if state:
                self.assertEqual(state.bytes(), before)
                state.assert_canaries()
            return result
        self.assertEqual(result, len(expected))
        self.assertEqual(out.bytes(), expected + b'\xcc' * (capacity - len(expected)))
        if state:
            self.assertEqual(state.bytes(), before[:8] + struct.pack('<Q', ident) + before[16:])
            state.assert_canaries()
        return out.bytes()[:result]

    def test_original_envelope_layout_and_base64_padding(self):
        self.assertEqual(self.encode(b'', 8000, 1, 1),
                         b'{"label":"rtvi-ai","type":"raw-audio","id":"1","data":{"base64Audio":"","numChannels":1,"sampleRate":8000}}')
        for frames in range(12):
            for channels in (1, 2, 3):
                raw = bytes(range(2 * frames * channels))
                self.encode(raw, 16000, channels, 7)
        self.encode(bytes(range(256)), 48000, 1, 123)

    def test_decimal_widths_full_ids_and_unsigned_channel_domain(self):
        for ident in (0, 1, 9, 10, 99, 100, (1 << 63) - 1, 1 << 63, (1 << 64) - 1):
            for rate in (1, 8000, 0xFFFFFFFF):
                for channels in (1, 32767, 32768, 65535):
                    self.encode(b'', rate, channels, ident)
        self.encode(bytes(2 * 65535), 8000, 65535, (1 << 64) - 1)

    def test_deterministic_audio_records(self):
        rng = random.Random(33678)
        for _ in range(1200):
            channels = rng.choice([1, 2, 4, 8])
            raw = rng.randbytes(2 * channels * rng.randrange(80))
            self.encode(raw, rng.choice([1, 8000, 16000, 48000, 0xFFFFFFFF]), channels, rng.getrandbits(64))

    def test_client_counter_commits_only_successful_messages(self):
        state = self.state()
        original = self.original.pc_rtvi_original_client_new() if self.original else None
        try:
            rng = random.Random(9907)
            for _ in range(350):
                operation = rng.randrange(5)
                if operation == 0:
                    self.assertEqual(self.encode(b'x', 8000, 1, state=state, original_client=original), INVALID)
                elif operation == 1:
                    self.assertEqual(self.encode(b'', 0, 1, state=state, original_client=original), INVALID)
                elif operation == 2:
                    self.assertEqual(self.encode(b'\0\0', 8000, 1, capacity=4, state=state,
                                                 original_client=original), SMALL)
                else:
                    self.encode(rng.randbytes(2 * rng.randrange(32)), 16000, 1,
                                state=state, original_client=original)
            self.assertEqual(self.encode(bytes(MAX), 8000, 1, state=state, original_client=original), LIMIT)
            self.encode(b'', 16000, 1, state=state, original_client=original)
        finally:
            if original:
                self.original.pc_rtvi_original_client_free(original)

    def test_counter_exhaustion_and_error_precedence(self):
        state = self.state()
        # The state record is caller-owned; this seeds the private boundary test.
        C.memmove(C.c_void_p(state.ptr.value + 8), struct.pack('<Q', (1 << 64) - 2), 8)
        self.encode(b'', 8000, 1, state=state)
        self.assertEqual(self.encode(b'', 8000, 1, state=state), EXHAUSTED)
        self.assertEqual(self.encode(b'x', 8000, 1, state=state), INVALID)
        self.assertEqual(self.encode(bytes(MAX), 8000, 1, state=state), EXHAUSTED)

    def test_capacity_and_wire_limit_before_mutation(self):
        expected = reference(b'\0\0', 8000, 1, 2)
        for capacity in (0, 1, len(expected) - 1, len(expected)):
            result = self.encode(b'\0\0', 8000, 1, 2, capacity=capacity)
            self.assertEqual(result, SMALL if capacity < len(expected) else expected)
        # Find the actual largest allowed aligned PCM input for several widths.
        for ident in (1, 100, (1 << 64) - 1):
            fixed = len(reference(b'', 8000, 1, ident))
            n = ((MAX - fixed) // 4 * 3) // 2 * 2
            self.encode(bytes(n), 8000, 1, ident, capacity=MAX)
            self.assertEqual(self.encode(bytes(n + 2), 8000, 1, ident, capacity=MAX), LIMIT)
        for rate, channels, raw in [(0, 1, b''), (1, 0, b''), (1, 65536, b''),
                                    (1, 0xFFFFFFFF, b''), (1, 1, b'x'), (1, 2, b'xx')]:
            self.assertEqual(self.encode(raw, rate, channels), INVALID)

    def test_state_initialization_validation_and_unaligned_storage(self):
        for size in (0, 1, 15):
            state = Buffer(size, fill=0xCC)
            self.assertEqual(self.lib.pc_rtvi_client_init(state.ptr, state.size), SMALL)
            self.assertEqual(state.bytes(), b'\xcc' * size)
        state, source, out = Buffer(24, fill=0xCC), Buffer(b''), Buffer(256, fill=0xCC)
        self.assertEqual(self.lib.pc_rtvi_client_encode_audio(state.ptr, state.size, source.ptr,
                                                              source.size, 8000, 1, out.ptr, out.size), STATE)
        self.assertEqual(state.bytes(), b'\xcc' * 24)
        self.assertEqual(out.bytes(), b'\xcc' * 256)
        unaligned = C.c_void_p(state.ptr.value + 1)
        self.assertEqual(self.lib.pc_rtvi_client_init(unaligned, 16), 0)
        self.assertEqual(state.bytes(), b'\xcc' + b'HIARTVI1' + bytes(8) + b'\xcc' * 7)
        self.assertEqual(self.lib.pc_rtvi_client_encode_audio(unaligned, 16, source.ptr, 0,
                                                              8000, 1, out.ptr, out.size), len(reference(b'', 8000, 1, 1)))
        state.assert_canaries(); out.assert_canaries()

    def test_borrowed_guards_reject_before_state_or_output_changes(self):
        state, source, out = self.state(), Buffer(b'\0\0'), Buffer(256, fill=0xCC)
        before = state.bytes()
        fn = self.lib.pc_rtvi_client_encode_audio
        self.assertEqual(fn(None, 16, source.ptr, 2, 8000, 1, out.ptr, out.size) >> 32, 2)
        self.assertEqual(fn(state.ptr, state.size, source.ptr, MAX + 1, 8000, 1, out.ptr, out.size) >> 32, 1)
        self.assertEqual(fn(state.ptr, state.size, source.ptr, 2, 8000, 1, state.ptr, state.size) >> 32, 4)
        self.assertEqual(fn(state.ptr, state.size, state.ptr, 2, 8000, 1, out.ptr, out.size) >> 32, 4)
        self.assertEqual(state.bytes(), before)
        self.assertEqual(out.bytes(), b'\xcc' * 256)
        state.assert_canaries(); source.assert_canaries(); out.assert_canaries()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--build-original-oracle', type=Path)
    parser.add_argument('--oracle-library', type=Path)
    parser.add_argument('--cargo', default='cargo')
    parser.add_argument('--rustc')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    if args.build_original_oracle:
        from build_rtvi_audio_oracle import build
        args.oracle_library = build(args.build_original_oracle, args.cargo, args.rustc)
    if args.oracle_library:
        os.environ['PIPECAT_RTVI_AUDIO_ORACLE'] = str(args.oracle_library.resolve())
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(RtviAudioNativeTests))
    if args.report:
        receipt = getattr(getattr(RtviAudioNativeTests, 'lib', None), 'hia_receipt', {})
        report = dict(schema='pipecat.hia.rtvi-audio-test.v1', status='PASS' if result.wasSuccessful() else 'FAIL',
                      tests_run=result.testsRun, errors=len(result.errors), failures=len(result.failures),
                      skipped=len(result.skipped), original_oracle_used=RtviAudioNativeTests.original is not None,
                      original_oracle_calls=RtviAudioNativeTests.original_calls,
                      source_sha256=receipt.get('source_sha256'), inputs=receipt.get('inputs'),
                      live_transport_qualified=False, whole_rtvi_rewritten=False)
        args.report.write_text(json.dumps(report, indent=2) + '\n')
    return 0 if result.wasSuccessful() else 1


if __name__ == '__main__':
    raise SystemExit(main())
