"""Run emitted HIA audio code against exhaustive independent G.711 fixtures."""
from __future__ import annotations

import ctypes as C
import io
import math
from pathlib import Path
import random
import struct
import unittest
import wave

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


def make_wav(data, rate=24000, channels=2):
    stream = io.BytesIO()
    with wave.open(stream, "wb") as writer:
        writer.setnchannels(channels)
        writer.setsampwidth(2)
        writer.setframerate(rate)
        writer.writeframes(data[:len(data) - len(data) % (2 * channels)])
    return stream.getvalue()


def riff(chunks):
    body = b"WAVE" + b"".join(chunks)
    return b"RIFF" + struct.pack("<I", len(body)) + body


def chunk(name, data):
    return name + struct.pack("<I", len(data)) + data + (b"\x00" if len(data) % 2 else b"")


class WavNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("audio/wav")

    def encode(self, data, rate, channels, expected):
        source = Guarded(data)
        output = Guarded(capacity=len(expected) + 9)
        result = self.module.pc_pcm_to_wav(*source.arguments(), *output.arguments(), rate, channels)
        self.assertEqual(result, len(expected))
        self.assertEqual(output.bytes(), expected + b"\xcc" * 9)
        source.check(self, unchanged=True)
        output.check(self)

    def decode(self, encoded, expected, rate=24000, channels=2, offset=44):
        source = Guarded(encoded)
        info = Guarded(capacity=31)
        output = Guarded(capacity=len(expected) + 17)
        result = self.module.pc_read_pcm16_wav(*source.arguments(), *info.arguments())
        self.assertEqual(result, len(expected))
        wanted = struct.pack("<QQIHH", offset, len(expected), rate, channels, channels * 2)
        self.assertEqual(info.bytes(), wanted + b"\xcc" * 7)
        info2 = Guarded(capacity=31)
        result = self.module.pc_wav_to_pcm(*source.arguments(), *output.arguments(), *info2.arguments())
        self.assertEqual(result, len(expected))
        self.assertEqual(output.bytes(), expected + b"\xcc" * 17)
        self.assertEqual(info2.bytes(), wanted + b"\xcc" * 7)
        source.check(self, unchanged=True)
        info.check(self)
        info2.check(self)
        output.check(self)

    def reject(self, encoded, expected=None):
        source = Guarded(encoded)
        info = Guarded(capacity=32)
        output = Guarded(capacity=max(100, len(encoded)))
        result = self.module.pc_read_pcm16_wav(*source.arguments(), *info.arguments())
        self.assertEqual(result >> 32, 0)
        self.assertTrue(result & 0x80000000, result)
        if expected is not None:
            self.assertEqual(result, expected)
        self.assertEqual(self.module.pc_wav_to_pcm(*source.arguments(), *output.arguments(),
                                                   *info.arguments()), result)
        source.check(self, unchanged=True)
        info.check(self, unchanged=True)
        output.check(self, unchanged=True)

    def test_wave_golden_and_trailing_partial_channel_frame(self):
        original = (FIXTURES / "stereo.wav").read_bytes()
        data = pcm([1, -2, 3, -4, 5])
        self.encode(data, 24000, 2, original)
        self.decode(original, data[:8])
        for data, channels in ((b"", 1), (b"\x01", 1), (b"\x01\x00\x99", 1),
                               (pcm([1, -2, 3]), 2), (bytes(range(17)), 3)):
            expected = make_wav(data, 16000, channels)
            self.encode(data, 16000, channels, expected)
            whole = data[:len(data) - len(data) % (channels * 2)]
            self.decode(expected, whole, 16000, channels)

    def test_python_wave_producer_randomized_formats(self):
        rng = random.Random(0x57415645)
        for _ in range(90):
            rate = rng.choice([1, 8000, 16000, 22050, 44100, 48000, 192000])
            channels = rng.choice([1, 2, 3, 6, 8, 32])
            data = rng.randbytes(rng.randrange(1024))
            expected = make_wav(data, rate, channels)
            self.encode(data, rate, channels, expected)
            self.decode(expected, data[:len(data) - len(data) % (channels * 2)], rate, channels)

    def test_unknown_chunks_odd_padding_extensions_and_data_before_format(self):
        raw = make_wav(pcm([1, -2]), 8000, 1)
        fmt_data, data = raw[20:36], raw[44:]
        self.decode(riff([chunk(b"JUNK", b"x"), chunk(b"fmt ", fmt_data),
                          chunk(b"data", data)]), data, 8000, 1, offset=54)
        self.decode(riff([chunk(b"data", data), chunk(b"fmt ", fmt_data)]),
                    data, 8000, 1, offset=20)
        self.decode(riff([chunk(b"fmt ", fmt_data + b"extension"), chunk(b"data", data)]),
                    data, 8000, 1, offset=54)
        self.decode(raw + b"ignored bytes beyond the declared RIFF extent", data, 8000, 1)
        rng = random.Random(0x43484B53)
        for _ in range(100):
            prefix = [chunk(b"JUNK", rng.randbytes(rng.randrange(31))) for _ in range(rng.randrange(5))]
            suffix = [chunk(b"LIST", rng.randbytes(rng.randrange(31))) for _ in range(rng.randrange(5))]
            chunks = prefix + [chunk(b"fmt ", fmt_data), chunk(b"data", data)] + suffix
            self.decode(riff(chunks), data, 8000, 1, offset=44 + sum(map(len, prefix)))

    def test_every_truncated_prefix_and_malformed_chunk_extent(self):
        original = make_wav(pcm([1, -2]), 8000, 1)
        for length in range(len(original)):
            self.reject(original[:length], 0x80000006)
        for offset, replacement in ((0, b"RF64"), (8, b"AVI "),
                                    (4, struct.pack("<I", 3)),
                                    (4, struct.pack("<I", 0xFFFFFFFF)),
                                    (16, struct.pack("<I", 15)),
                                    (16, struct.pack("<I", 0xFFFFFFFF)),
                                    (40, struct.pack("<I", 0xFFFFFFFF))):
            corrupted = bytearray(original)
            corrupted[offset:offset + len(replacement)] = replacement
            self.reject(bytes(corrupted))
        fmt, data = original[12:36], original[36:]
        self.reject(riff([fmt, data, b"x"]))
        self.reject(riff([fmt, data, b"JUNK\x01\x00\x00\x00x"]))
        self.reject(riff([chunk(b"fmt ", original[20:35]), data]))

    def test_reject_duplicate_missing_and_unsupported_chunks(self):
        original = make_wav(pcm([1, -2]), 8000, 1)
        fmt, data = original[12:36], original[36:]
        for chunks in ([fmt], [data], [], [fmt, fmt, data], [fmt, data, data],
                       [data, data, fmt], [fmt, data, chunk(b"fmt ", b"")]):
            self.reject(riff(chunks), 0x80000006)
        for offset, value in ((20, 3), (20, 0xFFFE), (34, 8), (34, 32), (32, 4)):
            bad = bytearray(original)
            struct.pack_into("<H", bad, offset, value)
            self.reject(bytes(bad), 0x80000006)
        bad = bytearray(original)
        struct.pack_into("<I", bad, 28, 16001)
        self.reject(bytes(bad), 0x80000006)

    def test_reader_format_errors_and_channel_alignment(self):
        original = make_wav(pcm([1, -2]), 8000, 1)
        for offset, fmt, value in ((22, "<H", 0), (22, "<H", 32768), (24, "<I", 0)):
            bad = bytearray(original)
            struct.pack_into(fmt, bad, offset, value)
            self.reject(bytes(bad), FORMAT_ERROR)
        bad = bytearray(original)
        struct.pack_into("<I", bad, 24, 0xFFFFFFFF)
        self.reject(bytes(bad), 0x80000005)
        self.reject(riff([original[12:36], chunk(b"data", b"x")]), FRAME_ERROR)
        stereo = make_wav(pcm([1, -2]), 24000, 2)
        self.reject(riff([stereo[12:36], chunk(b"data", b"\x01\x00")]), FRAME_ERROR)

    def test_writer_capacity_format_and_overflow_errors_are_atomic(self):
        for rate, channels, capacity, status in ((0, 1, 100, FORMAT_ERROR),
                                                 (8000, 0, 100, FORMAT_ERROR),
                                                 (8000, 32768, 100, FORMAT_ERROR),
                                                 (0xFFFFFFFF, 2, 100, 0x80000005),
                                                 (8000, 1, 47, CAPACITY_ERROR),
                                                 (8000, 1, 0, CAPACITY_ERROR)):
            source = Guarded(pcm([1, -2]))
            output = Guarded(capacity=capacity)
            self.assertEqual(self.module.pc_pcm_to_wav(*source.arguments(), *output.arguments(),
                                                       rate, channels), status)
            source.check(self, unchanged=True)
            output.check(self, unchanged=True)

    def test_reader_capacity_and_alias_errors_are_atomic(self):
        source = Guarded(make_wav(pcm([1, -2]), 8000, 1))
        for info_size, output_size in ((23, 4), (24, 3)):
            info, output = Guarded(capacity=info_size), Guarded(capacity=output_size)
            self.assertEqual(self.module.pc_wav_to_pcm(*source.arguments(), *output.arguments(),
                                                       *info.arguments()), CAPACITY_ERROR)
            info.check(self, unchanged=True)
            output.check(self, unchanged=True)
        info = Guarded(capacity=24)
        self.assertEqual(self.module.pc_wav_to_pcm(*source.arguments(), info.pointer, 4,
                                                   *info.arguments()), 4 << 32)
        self.assertEqual(self.module.pc_read_pcm16_wav(*source.arguments(), source.pointer, 24), 4 << 32)
        info.check(self, unchanged=True)
        source.check(self, unchanged=True)


def f32_gain_reference(sample, bits):
    """Independent host IEEE-754 multiplication, rounded to f32 before truncation."""
    factor = struct.unpack("<f", struct.pack("<I", bits))[0]
    if not math.isfinite(factor):
        return -(1 << 31)
    exact = sample * factor
    try:
        rounded = struct.unpack("<f", struct.pack("<f", exact))[0]
    except OverflowError:
        rounded = math.copysign(math.inf, exact)
    return int(max(-32768, min(32767, rounded)))


class GainNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("audio/gain")

    def test_float32_rounding_occurs_before_truncation(self):
        # These would each lose one unit if the exact real product were simply
        # truncated, without the original float32 multiplication's rounding.
        cases = [(820, 0x41ED12BB, 24300), (9013, 0x3F63EFFB, 8025),
                 (7315, 0x3F200A14, 4573), (29235, 0x3F1C7D5C, 17871),
                 (2849, 0x40D956E4, 19350)]
        for sample, bits, expected in cases:
            self.assertEqual(self.module.pc_scale_sample_f32_bits(sample, bits), expected)
            self.assertEqual(self.module.pc_scale_sample_f32_bits(-sample, bits), -expected)
            self.assertEqual(self.module.pc_scale_sample_f32_bits(sample, bits ^ 0x80000000), -expected)

    def test_every_sample_at_selected_float32_factors(self):
        samples = list(range(-32768, 32768))
        data = pcm(samples)
        for bits in (0, 0x80000000, 1, 0x007FFFFF, 0x00800000,
                     0x3F000000, 0x3F800000, 0x3DCCCCCD, 0xBF000000,
                     0xC0000000, 0x3F7FFFFF, 0x3F800001, 0x7F7FFFFF, 0xFF7FFFFF):
            source, output = Guarded(data), Guarded(capacity=len(data) + 13)
            self.assertEqual(self.module.pc_scale_audio_f32_bits(*source.arguments(),
                                                                 *output.arguments(), bits), len(data))
            expected = pcm(f32_gain_reference(sample, bits) for sample in samples)
            self.assertEqual(output.bytes(), expected + b"\xcc" * 13, hex(bits))
            source.check(self, unchanged=True)
            output.check(self)

    def test_random_float32_patterns_and_pcm_samples(self):
        rng = random.Random(0x46333247)
        for _ in range(100000):
            sample, bits = rng.randrange(-32768, 32768), rng.getrandbits(32)
            self.assertEqual(self.module.pc_scale_sample_f32_bits(sample, bits),
                             f32_gain_reference(sample, bits), (sample, hex(bits)))

    def test_exponent_mantissa_sign_boundaries(self):
        for exponent in range(256):
            for fraction in (0, 1, 2, 0x3FFFFF, 0x400000, 0x7FFFFE, 0x7FFFFF):
                for sign in (0, 0x80000000):
                    bits = sign | (exponent << 23) | fraction
                    for sample in (-32768, -32767, -3, -1, 0, 1, 3, 32767):
                        self.assertEqual(self.module.pc_scale_sample_f32_bits(sample, bits),
                                         f32_gain_reference(sample, bits), (sample, hex(bits)))

    def test_nonfinite_factor_and_invalid_buffers_are_atomic(self):
        for bits in (0x7F800000, 0xFF800000, 0x7F800001, 0x7FC00000, 0xFFFFFFFF):
            for data in (b"", b"x", pcm([-32768, 0, 32767])):
                source, output = Guarded(data), Guarded(capacity=20)
                self.assertEqual(self.module.pc_scale_audio_f32_bits(*source.arguments(),
                                                                     *output.arguments(), bits), FORMAT_ERROR)
                source.check(self, unchanged=True)
                output.check(self, unchanged=True)
        for data, capacity, status in ((b"x", 10, FRAME_ERROR), (pcm([1, -2]), 3, CAPACITY_ERROR)):
            source, output = Guarded(data), Guarded(capacity=capacity)
            self.assertEqual(self.module.pc_scale_audio_f32_bits(*source.arguments(),
                                                                 *output.arguments(), 0x3F800000), status)
            source.check(self, unchanged=True)
            output.check(self, unchanged=True)
        self.assertEqual(self.module.pc_scale_audio_f32_bits(None, 0, None, 0, 0x3F800000), 0)

    def test_original_gain_examples(self):
        values = [-32768, -3, -1, 0, 1, 3, 32767]
        for bits, expected in ((0x3F000000, [-16384, -1, 0, 0, 0, 1, 16383]),
                               (0xC0000000, [32767, 6, 2, 0, -2, -6, -32768])):
            source, output = Guarded(pcm(values)), Guarded(capacity=2 * len(values))
            self.assertEqual(self.module.pc_scale_audio_f32_bits(*source.arguments(),
                                                                 *output.arguments(), bits), len(values) * 2)
            self.assertEqual(output.bytes(), pcm(expected))
            source.check(self, unchanged=True)
            output.check(self)


class StreamNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("audio/stream")

    def state(self, channels=1, frames=1, rate=48000, extra=0):
        state = Guarded(capacity=48 + channels * frames * 2 - 1 + extra)
        self.assertEqual(self.module.pc_pcm_stream_init(*state.arguments(), rate, channels, frames), 0)
        self.assertEqual(struct.unpack("<6Q", state.bytes()[:48]),
                         (int.from_bytes(b"HIAPCMS1", "little"), rate, channels,
                          channels * 2, channels * frames * 2, 0))
        state.check(self)
        return state

    def push(self, state, data, expected, pending):
        source, output = Guarded(data), Guarded(capacity=len(expected) + 13)
        result = self.module.pc_pcm_stream_push(*state.arguments(), *source.arguments(), *output.arguments())
        self.assertEqual(result, len(expected))
        self.assertEqual(output.bytes(), expected + b"\xcc" * 13)
        self.assertEqual(self.module.pc_pcm_stream_pending(*state.arguments()), len(pending))
        self.assertEqual(state.bytes()[48:48 + len(pending)], pending)
        self.assertEqual(struct.unpack_from("<Q", state.bytes(), 40)[0], len(pending))
        state.check(self)
        source.check(self, unchanged=True)
        output.check(self)

    def test_decoder_arbitrary_byte_splits_match_whole_pcm(self):
        data = pcm([-32768, -30000, -3, -1, 0, 1, 3, 30000, 32767] * 8)
        for channels in (1, 2, 3, 4, 8):
            for split in range(len(data) + 1):
                state = self.state(channels=channels)
                retained = b""
                emitted = b""
                for incoming in (data[:split], b"", data[split:]):
                    joined = retained + incoming
                    count = len(joined) - len(joined) % (channels * 2)
                    output, retained = joined[:count], joined[count:]
                    self.push(state, incoming, output, retained)
                    emitted += output
                self.assertEqual(emitted, data)
                self.assertEqual(self.module.pc_pcm_stream_finish(*state.arguments()), 0)

    def test_chunker_random_chunk_boundaries_and_recoverable_flush(self):
        rng = random.Random(0x5354524D)
        for channels, frames in ((1, 1), (1, 13), (2, 3), (3, 7), (8, 9)):
            chunk_bytes = channels * frames * 2
            state = self.state(channels, frames)
            retained = b""
            whole_input = b""
            whole_output = b""
            for _ in range(180):
                incoming = rng.randbytes(rng.randrange(135))
                joined = retained + incoming
                count = len(joined) - len(joined) % chunk_bytes
                output, retained = joined[:count], joined[count:]
                self.push(state, incoming, output, retained)
                whole_input += incoming
                whole_output += output
            needed = (-len(retained)) % (channels * 2)
            incoming = rng.randbytes(needed)
            joined = retained + incoming
            count = len(joined) - len(joined) % chunk_bytes
            output, retained = joined[:count], joined[count:]
            self.push(state, incoming, output, retained)
            whole_input += incoming
            whole_output += output
            final = Guarded(capacity=len(retained) + 7)
            self.assertEqual(self.module.pc_pcm_stream_flush(*state.arguments(), *final.arguments()), len(retained))
            self.assertEqual(final.bytes(), retained + b"\xcc" * 7)
            self.assertEqual(whole_output + retained, whole_input)
            self.assertEqual(self.module.pc_pcm_stream_pending(*state.arguments()), 0)
            self.assertEqual(self.module.pc_pcm_stream_finish(*state.arguments()), 0)
            final.check(self)
            state.check(self)

    def test_incomplete_finish_and_flush_preserve_tail_for_retry(self):
        state = self.state(channels=2, frames=3)
        self.push(state, b"abcde", b"", b"abcde")
        before = state.storage.raw
        output = Guarded(capacity=30)
        self.assertEqual(self.module.pc_pcm_stream_finish(*state.arguments()), FRAME_ERROR)
        self.assertEqual(self.module.pc_pcm_stream_flush(*state.arguments(), *output.arguments()), FRAME_ERROR)
        self.assertEqual(state.storage.raw, before)
        output.check(self, unchanged=True)
        self.push(state, b"fgh", b"", b"abcdefgh")
        self.assertEqual(self.module.pc_pcm_stream_flush(*state.arguments(), *output.arguments()), 8)
        self.assertEqual(output.bytes(), b"abcdefgh" + b"\xcc" * 22)
        self.assertEqual(self.module.pc_pcm_stream_pending(*state.arguments()), 0)
        self.push(state, b"ijklmnopqrst", b"ijklmnopqrst", b"")

    def test_output_backpressure_is_atomic_and_can_retry(self):
        state = self.state(channels=1, frames=4)
        self.push(state, b"abc", b"", b"abc")
        source, output = Guarded(b"defghijklmnopq"), Guarded(capacity=15)
        before = state.storage.raw
        self.assertEqual(self.module.pc_pcm_stream_push(*state.arguments(), *source.arguments(),
                                                        *output.arguments()), CAPACITY_ERROR)
        self.assertEqual(state.storage.raw, before)
        source.check(self, unchanged=True)
        output.check(self, unchanged=True)
        self.push(state, b"defghijklmnopq", b"abcdefghijklmnop", b"q")
        self.push(state, b"r", b"", b"qr")
        too_short = Guarded(capacity=1)
        before = state.storage.raw
        self.assertEqual(self.module.pc_pcm_stream_flush(*state.arguments(), *too_short.arguments()), CAPACITY_ERROR)
        self.assertEqual(state.storage.raw, before)
        too_short.check(self, unchanged=True)
        enough = Guarded(capacity=2)
        self.assertEqual(self.module.pc_pcm_stream_flush(*state.arguments(), *enough.arguments()), 2)
        self.assertEqual(enough.bytes(), b"qr")

    def test_reset_drops_only_pending_audio_and_preserves_format(self):
        state = self.state(channels=2, frames=3)
        self.push(state, b"abcde", b"", b"abcde")
        header = state.bytes()[:40]
        self.assertEqual(self.module.pc_pcm_stream_reset(*state.arguments()), 0)
        self.assertEqual(state.bytes()[:40], header)
        self.assertEqual(self.module.pc_pcm_stream_pending(*state.arguments()), 0)
        self.assertEqual(self.module.pc_pcm_stream_finish(*state.arguments()), 0)
        self.push(state, b"123456789abc", b"123456789abc", b"")

    def test_invalid_state_is_rejected_by_every_operation_before_writes(self):
        good = self.state(channels=2, frames=3).bytes()
        cases = [b"", bytes(47), bytes(len(good))]
        for index, value in ((0, 0), (1, 0), (1, 1 << 32), (2, 0), (2, 32768),
                             (3, 0), (3, 2), (4, 0), (4, 3), (4, 16),
                             (4, (1 << 64) - 1), (5, 12), (5, (1 << 64) - 1)):
            bad = bytearray(good)
            struct.pack_into("<Q", bad, index * 8, value)
            cases.append(bytes(bad))
        for bad in cases:
            state, source, output = Guarded(bad), Guarded(b"audio"), Guarded(capacity=50)
            for fn in (self.module.pc_pcm_stream_finish, self.module.pc_pcm_stream_pending,
                       self.module.pc_pcm_stream_reset):
                self.assertEqual(fn(*state.arguments()), 0x80000007)
                state.check(self, unchanged=True)
            self.assertEqual(self.module.pc_pcm_stream_push(*state.arguments(), *source.arguments(),
                                                            *output.arguments()), 0x80000007)
            self.assertEqual(self.module.pc_pcm_stream_flush(*state.arguments(), *output.arguments()), 0x80000007)
            state.check(self, unchanged=True)
            source.check(self, unchanged=True)
            output.check(self, unchanged=True)

    def test_init_configuration_and_exact_state_capacity(self):
        for rate, channels, frames, capacity, expected in (
                (0, 1, 1, 100, FORMAT_ERROR), (48000, 0, 1, 100, FORMAT_ERROR),
                (48000, 32768, 1, 100, FORMAT_ERROR), (48000, 1, 0, 100, FORMAT_ERROR),
                (48000, 1, 1, 48, CAPACITY_ERROR), (48000, 1, 1, 0, CAPACITY_ERROR),
                (48000, 32767, 0xFFFFFFFF, 100, CAPACITY_ERROR),
                (48000, 2, 3, 58, CAPACITY_ERROR)):
            state = Guarded(capacity=capacity)
            self.assertEqual(self.module.pc_pcm_stream_init(*state.arguments(), rate, channels, frames), expected)
            state.check(self, unchanged=True)
        self.state(channels=2, frames=3)
        large = self.state(channels=32767, frames=1, rate=0xFFFFFFFF)
        data = b"\x7f" * (2 * 32767 - 1)
        self.push(large, data, b"", data)
        self.push(large, b"\x00", data + b"\x00", b"")

    def test_borrowed_alias_failure_preserves_stream_state(self):
        state = self.state(channels=1, frames=4)
        before = state.storage.raw
        output = Guarded(capacity=20)
        self.assertEqual(self.module.pc_pcm_stream_push(*state.arguments(), state.pointer + 48, 2,
                                                        *output.arguments()), 4 << 32)
        self.assertEqual(self.module.pc_pcm_stream_flush(*state.arguments(), state.pointer + 48, 2), 4 << 32)
        self.assertEqual(state.storage.raw, before)
        output.check(self, unchanged=True)


if __name__ == "__main__":
    unittest.main()
