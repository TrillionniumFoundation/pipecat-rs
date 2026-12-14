"""Exercise the filter ABI, complete G.711 codebooks and error translation."""
from __future__ import annotations
from pathlib import Path
import struct
import unittest
from native import load_module
from test_audio_native import Guarded

FIXTURES = Path(__file__).resolve().parents[2] / "rust/crates/pipecat-audio/tests/fixtures"
CAPACITY = 1 << 20

class AudioFilterNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.module = load_module("audio/filters")

    def apply(self, name, data, expected, status=None, output_size=None):
        source = Guarded(data)
        size = len(expected) + 9 if output_size is None else output_size
        output, workspace = Guarded(capacity=size), Guarded(capacity=31)
        result = getattr(self.module, "pc_filter_" + name)(
            *source.arguments(), *output.arguments(), *workspace.arguments())
        self.assertEqual(result, len(expected) if status is None else status)
        if status is None:
            self.assertEqual(output.bytes(), expected + b"\xcc" * (size - len(expected)))
        output.check(self, unchanged=status is not None)
        source.check(self, unchanged=True)
        workspace.check(self, unchanged=True)

    def test_exhaustive_codebooks(self):
        samples = struct.pack("<65536h", *range(-32768, 32768))
        for codec in ("ulaw", "alaw"):
            self.apply("pcm_to_" + codec, samples, (FIXTURES / (codec + "-encode.bin")).read_bytes())
            self.apply(codec + "_to_pcm", bytes(range(256)),
                (FIXTURES / (codec + "-decode.pcm")).read_bytes())

    def test_empty_and_zero_extent_workspace(self):
        for name in ("pcm_to_ulaw", "ulaw_to_pcm", "pcm_to_alaw", "alaw_to_pcm"):
            self.apply(name, b"", b"")
            self.assertEqual(getattr(self.module, "pc_filter_" + name)(None, 0, None, 0, None, 0), 0)

    def test_odd_pcm_is_invalid_without_publication(self):
        for codec in ("ulaw", "alaw"):
            for length in (1, 3, 255, 1023):
                self.apply("pcm_to_" + codec, b"\x12" * length, b"", 0xFFFFFFFF, length)

    def test_short_output_is_capacity_without_publication(self):
        for codec in ("ulaw", "alaw"):
            self.apply("pcm_to_" + codec, b"\0" * 6, b"", 0xFFFFFFFE, 2)
            self.apply(codec + "_to_pcm", bytes(range(256)), b"", 0xFFFFFFFE, 511)
            self.apply(codec + "_to_pcm", b"\xff", b"", 0xFFFFFFFE, 0)

    def test_exact_bounded_extents(self):
        for codec in ("ulaw", "alaw"):
            codebook = (FIXTURES / (codec + "-encode.bin")).read_bytes()
            encoded_zero = bytes([codebook[32768]])
            self.apply("pcm_to_" + codec, b"\0" * CAPACITY,
                encoded_zero * (CAPACITY // 2), output_size=CAPACITY // 2)
            decoded = (FIXTURES / (codec + "-decode.pcm")).read_bytes()[510:512]
            self.apply(codec + "_to_pcm", b"\xff" * (CAPACITY // 2),
                decoded * (CAPACITY // 2), output_size=CAPACITY)
            self.apply(codec + "_to_pcm", b"\xff" * (CAPACITY // 2 + 1),
                b"", 0xFFFFFFFE, CAPACITY)

    def test_three_buffer_abi_guards(self):
        source, output, work = Guarded(b"\0" * 4), Guarded(capacity=8), Guarded(capacity=8)
        fn = self.module.pc_filter_pcm_to_ulaw
        self.assertEqual(fn(source.pointer, CAPACITY + 1, *output.arguments(), *work.arguments()), 1 << 32)
        self.assertEqual(fn(*source.arguments(), *output.arguments(), work.pointer, CAPACITY + 1), 1 << 32)
        self.assertEqual(fn(*source.arguments(), *output.arguments(), None, 1), 2 << 32)
        self.assertEqual(fn(*source.arguments(), *output.arguments(), (1 << 64) - 1, 2), 3 << 32)
        self.assertEqual(fn(*source.arguments(), *output.arguments(), output.pointer + 1, 3), 4 << 32)
        self.assertEqual(fn(*source.arguments(), *output.arguments(), source.pointer + 1, 3), 4 << 32)
        for buf in (source, output, work):
            buf.check(self, unchanged=True)

if __name__ == "__main__":
    unittest.main()
