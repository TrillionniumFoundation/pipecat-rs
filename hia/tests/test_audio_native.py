"""Run emitted HIA audio code against exhaustive independent G.711 fixtures."""
from __future__ import annotations

import ctypes as C
from pathlib import Path
import random
import struct
import unittest

from native import load_module


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "rust/crates/pipecat-audio/tests/fixtures"
PTR, U64 = C.c_void_p, C.c_uint64
FRAME_ERROR = 0x80000001
CAPACITY_ERROR = 0x80000002
EMPTY_ERROR = 0x80000003
FORMAT_ERROR = 0x80000004
EXTENT = 1 << 20


def pcm(samples):
    values = list(samples)
    return struct.pack("<" + str(len(values)) + "h", *values)


class Guarded:
    """Unaligned buffers with canaries and a snapshot for rejection atomicity."""

    def __init__(self, data=b"", capacity=None):
        self.size = len(data) if capacity is None else capacity
        self.prefix = b"\xa7" * 31
        self.suffix = b"\x5b" * 33
        payload = data if capacity is None else b"\xcc" * capacity
        self.storage = C.create_string_buffer(self.prefix + payload + self.suffix)
        self.pointer = C.addressof(self.storage) + len(self.prefix)
        self.original = self.storage.raw

    def arguments(self):
        return self.pointer, self.size

    def bytes(self):
        return self.storage.raw[len(self.prefix):len(self.prefix) + self.size]

    def check(self, testcase, unchanged=False):
        raw = self.storage.raw
        testcase.assertEqual(raw[:len(self.prefix)], self.prefix)
        testcase.assertEqual(raw[len(self.prefix) + self.size:-1], self.suffix)
        if unchanged:
            testcase.assertEqual(raw, self.original)


class AudioNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("audio/audio")
        for codec in ("ulaw", "alaw"):
            encode = getattr(cls.module, "pc_encode_" + codec)
            encode.argtypes, encode.restype = [C.c_int16], C.c_uint8
            decode = getattr(cls.module, "pc_decode_" + codec)
            decode.argtypes, decode.restype = [C.c_uint8], C.c_int16
            for name in ("pc_pcm_to_" + codec, "pc_" + codec + "_to_pcm"):
                fn = getattr(cls.module, name)
                fn.argtypes, fn.restype = [PTR, U64, PTR, U64], U64
        for name in ("pc_mix_audio", "pc_interleave_stereo_audio"):
            fn = getattr(cls.module, name)
            fn.argtypes, fn.restype = [PTR, U64, PTR, U64, PTR, U64], U64
        cls.module.pc_is_silence.argtypes = [PTR, U64]
        cls.module.pc_is_silence.restype = U64
        cls.module.pc_saturating_add.argtypes = [C.c_int16, C.c_int16]
        cls.module.pc_saturating_add.restype = C.c_int16
        cls.module.pc_pcm_format_valid.argtypes = [C.c_uint32, C.c_uint16]
        cls.module.pc_pcm_format_valid.restype = C.c_bool
        cls.module.pc_pcm_frame_count.argtypes = [C.c_uint32, C.c_uint16, U64]
        cls.module.pc_pcm_frame_count.restype = C.c_int64

    def apply(self, name, inputs, expected, extra=11):
        sources = [Guarded(value) for value in inputs]
        output = Guarded(capacity=len(expected) + extra)
        arguments = [word for source in sources for word in source.arguments()]
        result = getattr(self.module, name)(*arguments, *output.arguments())
        self.assertEqual(result, len(expected), name)
        self.assertEqual(output.bytes()[:len(expected)], expected, name)
        self.assertEqual(output.bytes()[len(expected):], b"\xcc" * extra, name)
        output.check(self)
        for source in sources:
            source.check(self, unchanged=True)

    def reject(self, name, inputs, capacity, status):
        sources = [Guarded(value) for value in inputs]
        output = Guarded(capacity=capacity)
        arguments = [word for source in sources for word in source.arguments()]
        result = getattr(self.module, name)(*arguments, *output.arguments())
        self.assertEqual(result, status, name)
        output.check(self, unchanged=True)
        for source in sources:
            source.check(self, unchanged=True)

    def test_g711_exhaustive_independent_scalar_fixtures(self):
        for codec in ("ulaw", "alaw"):
            with self.subTest(codec=codec):
                encode = getattr(self.module, "pc_encode_" + codec)
                expected = (FIXTURES / (codec + "-encode.bin")).read_bytes()
                self.assertEqual(len(expected), 65536)
                self.assertEqual(bytes(encode(i) for i in range(-32768, 32768)), expected)
                decode = getattr(self.module, "pc_decode_" + codec)
                expected_pcm = (FIXTURES / (codec + "-decode.pcm")).read_bytes()
                self.assertEqual(len(expected_pcm), 512)
                self.assertEqual(pcm(decode(i) for i in range(256)), expected_pcm)

    def test_g711_exhaustive_independent_buffer_fixtures(self):
        all_samples = pcm(range(-32768, 32768))
        all_codes = bytes(range(256))
        for codec in ("ulaw", "alaw"):
            self.apply("pc_pcm_to_" + codec, [all_samples],
                       (FIXTURES / (codec + "-encode.bin")).read_bytes())
            self.apply("pc_" + codec + "_to_pcm", [all_codes],
                       (FIXTURES / (codec + "-decode.pcm")).read_bytes())
            self.apply("pc_pcm_to_" + codec, [b""], b"")
            self.apply("pc_" + codec + "_to_pcm", [b""], b"")
            self.assertEqual(getattr(self.module, "pc_pcm_to_" + codec)(None, 0, None, 0), 0)
            self.assertEqual(getattr(self.module, "pc_" + codec + "_to_pcm")(None, 0, None, 0), 0)

    def test_g711_failure_preserves_every_output_byte(self):
        for codec in ("ulaw", "alaw"):
            encode, decode = "pc_pcm_to_" + codec, "pc_" + codec + "_to_pcm"
            for length in (1, 3, 255, 1023):
                self.reject(encode, [b"\x12" * length], length, FRAME_ERROR)
            self.reject(encode, [pcm([-32768, 0, 32767])], 2, CAPACITY_ERROR)
            self.reject(decode, [bytes(range(256))], 511, CAPACITY_ERROR)
            self.reject(decode, [b"\xff"], 0, CAPACITY_ERROR)

    def test_saturating_add_for_every_sample_and_boundary_operands(self):
        add = self.module.pc_saturating_add
        for second in (-32768, -1, 0, 1, 32767):
            actual = pcm(add(first, second) for first in range(-32768, 32768))
            expected = pcm(max(-32768, min(32767, first + second))
                           for first in range(-32768, 32768))
            self.assertEqual(actual, expected, second)

    def test_mix_zero_padding_saturation_and_random_lengths(self):
        self.apply("pc_mix_audio", [pcm([30000, -30000, 10, -32768, 100]),
                                    pcm([10000, -10000, -5, -1])],
                   pcm([32767, -32768, 5, -32768, 100]))
        rng = random.Random(0x50434D)
        for _ in range(180):
            a = [rng.randrange(-32768, 32768) for _ in range(rng.randrange(300))]
            b = [rng.randrange(-32768, 32768) for _ in range(rng.randrange(300))]
            count = max(len(a), len(b))
            expected = pcm(max(-32768, min(32767,
                                          (a[i] if i < len(a) else 0) +
                                          (b[i] if i < len(b) else 0)))
                           for i in range(count))
            self.apply("pc_mix_audio", [pcm(a), pcm(b)], expected)
        self.apply("pc_mix_audio", [b"", pcm([-1, 2])], pcm([-1, 2]))
        self.apply("pc_mix_audio", [pcm([-1, 2]), b""], pcm([-1, 2]))
        self.apply("pc_mix_audio", [b"", b""], b"")

    def test_interleave_shorter_channel_and_random_lengths(self):
        self.apply("pc_interleave_stereo_audio", [pcm([1, 2, 3]), pcm([-1, -2])],
                   pcm([1, -1, 2, -2]))
        rng = random.Random(0x53544552)
        for _ in range(150):
            a = [rng.randrange(-32768, 32768) for _ in range(rng.randrange(300))]
            b = [rng.randrange(-32768, 32768) for _ in range(rng.randrange(300))]
            expected = pcm(value for pair in zip(a, b) for value in pair)
            self.apply("pc_interleave_stereo_audio", [pcm(a), pcm(b)], expected)
        self.apply("pc_interleave_stereo_audio", [b"", pcm([1, 2])], b"")
        self.apply("pc_interleave_stereo_audio", [pcm([1, 2]), b""], b"")

    def test_mix_and_interleave_reject_before_writing(self):
        for name in ("pc_mix_audio", "pc_interleave_stereo_audio"):
            for a, b in ((b"\x00", b""), (b"", b"\x00"), (b"\x00", b"\x00")):
                self.reject(name, [a, b], 100, FRAME_ERROR)
            self.reject(name, [pcm([1, 2, 3]), pcm([-1, -2, -3])], 5, CAPACITY_ERROR)

    def test_silence_inclusive_threshold_and_every_sample(self):
        fn = self.module.pc_is_silence
        storage = C.create_string_buffer(2)
        for sample in range(-32768, 32768):
            storage.raw = struct.pack("<h", sample)
            self.assertEqual(fn(C.addressof(storage), 2), int(-20 <= sample <= 20))
        for values, expected in (([-20, 0, 20], 1), ([-21, 0], 0), ([0, 21], 0)):
            source = Guarded(pcm(values))
            self.assertEqual(fn(*source.arguments()), expected)
            source.check(self, unchanged=True)
        self.assertEqual(fn(None, 0), EMPTY_ERROR)
        source = Guarded(b"\x00")
        self.assertEqual(fn(*source.arguments()), FRAME_ERROR)
        source.check(self, unchanged=True)

    def test_format_boundaries_and_exact_u64_frame_count(self):
        valid = self.module.pc_pcm_format_valid
        count = self.module.pc_pcm_frame_count
        for channels in range(65536):
            self.assertEqual(valid(48000, channels), 1 <= channels <= 32767)
        self.assertFalse(valid(0, 1))
        self.assertTrue(valid(0xFFFFFFFF, 32767))
        self.assertEqual(count(0, 1, 0), -4)
        self.assertEqual(count(16000, 0, 0), -4)
        self.assertEqual(count(16000, 32768, 0), -4)
        self.assertEqual(count(24000, 2, 12), 3)
        self.assertEqual(count(24000, 2, 10), -1)
        self.assertEqual(count(1, 1, (1 << 64) - 2), (1 << 63) - 1)
        self.assertEqual(count(1, 1, (1 << 64) - 1), -1)
        for channels in (1, 2, 3, 32767):
            for length in (0, 1, 2, 6, 65534, (1 << 64) - 2):
                expected = length // (2 * channels) if length % (2 * channels) == 0 else -1
                self.assertEqual(count(48000, channels, length), expected)

    def test_borrowed_abi_guards_reject_without_writes(self):
        fn = self.module.pc_pcm_to_ulaw
        source, output = Guarded(pcm([0, 1])), Guarded(capacity=8)
        self.assertEqual(fn(source.pointer, EXTENT + 1, *output.arguments()), 1 << 32)
        self.assertEqual(fn(*source.arguments(), output.pointer, EXTENT + 1), 1 << 32)
        self.assertEqual(fn(None, 2, *output.arguments()), 2 << 32)
        self.assertEqual(fn(*source.arguments(), None, 2), 2 << 32)
        self.assertEqual(fn((1 << 64) - 1, 2, *output.arguments()), 3 << 32)
        self.assertEqual(fn(*source.arguments(), source.pointer, 4), 4 << 32)
        self.assertEqual(fn(*source.arguments(), source.pointer + 1, 2), 4 << 32)
        source.check(self, unchanged=True)
        output.check(self, unchanged=True)

    def test_exact_extent_boundary_and_capacity_boundary(self):
        self.apply("pc_pcm_to_ulaw", [b"\x00" * EXTENT], b"\xff" * (EXTENT // 2), extra=0)
        self.apply("pc_ulaw_to_pcm", [b"\xff" * (EXTENT // 2)], b"\x00" * EXTENT, extra=0)
        self.apply("pc_mix_audio", [b"\x00" * EXTENT, b""], b"\x00" * EXTENT, extra=0)
        self.reject("pc_ulaw_to_pcm", [b"\xff" * ((EXTENT // 2) + 1)], EXTENT, CAPACITY_ERROR)


if __name__ == "__main__":
    unittest.main()
