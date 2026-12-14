"""Execute separately built HIA Frame encoder and borrowed decoder together."""
import random
import unittest
from native import load_module
import test_frame_decode_native as decoding
import test_frame_encode_native as encoding


class FrameRoundtripNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.writer = encoding.FrameEncodeNativeTests()
        cls.writer.lib = load_module('protocol/frame_encode')
        cls.reader = decoding.FrameDecodeNativeTests()
        cls.reader.lib = load_module('protocol/frame_decode')
        cls.reader.original = None  # The decoder suite owns live-oracle qualification.

    def encode(self, value):
        kind = value['kind']
        if kind == 4:
            name, args = 'message', [value['data']]
        else:
            name = {1: 'text', 2: 'audio', 3: 'transcription', 5: 'interruption'}[kind]
            args = [value['id'], value['name']]
            if kind in (1, 3):
                args.append(value['text'])
            if kind == 2:
                args.extend([value['audio'], value['sample_rate'], value['num_channels'],
                             value['pts'] is not None, value['pts'] or 0])
            if kind == 3:
                args.extend([value['user_id'], value['timestamp']])
        return self.writer.call(name, args)

    def test_all_five_variants_preserve_values_across_native_modules(self):
        rng = random.Random(448831)
        texts = [b'', b'\0', '你好🙂'.encode(), b'normal', b'\n\r\t']
        documents = [b'null', b'0', b'false', b'1.7976931348623157e308',
                     b' { "duplicate": 1, "duplicate": 2 } ',
                     '{"text":"你好🙂"}'.encode()]
        for kind in range(1, 6):
            for i in range(180):
                value = decoding.empty(kind)
                if kind == 4:
                    value['data'] = rng.choice(documents)
                else:
                    value.update(id=rng.getrandbits(64) if i % 3 else 0,
                                 name=rng.choice(texts))
                if kind in (1, 3):
                    value['text'] = rng.choice(texts)
                if kind == 3:
                    value.update(user_id=rng.choice(texts), timestamp=rng.choice(texts))
                if kind == 2:
                    channels = rng.choice([1, 2, 7])
                    value.update(sample_rate=rng.choice([1, 8000, 16000, (1 << 32) - 1]),
                                 num_channels=channels,
                                 audio=rng.randbytes(2 * channels * rng.randrange(32)),
                                 pts=rng.choice([None, 0, (1 << 64) - 1, rng.getrandbits(64)]))
                length, wire = self.encode(value)
                self.assertEqual(wire, decoding.canonical(value))
                decoded = self.reader.decode(wire)
                self.assertEqual(decoded, value)
                self.assertEqual(self.encode(decoded), (length, wire))

    def test_merged_oneof_decodes_then_reencodes_canonically(self):
        rng = random.Random(548119)
        for _ in range(300):
            raw = decoding.envelope(1, decoding.uint(1, rng.getrandbits(64)) +
                                    decoding.blob(2, b'name') + decoding.blob(3, b'old'))
            raw += decoding.blob(40, b'unknown') + decoding.envelope(
                1, decoding.uint(1, rng.getrandbits(64)) + decoding.blob(3, b''))
            if rng.randrange(2):
                raw += decoding.envelope(5, decoding.blob(2, b'replacement'))
                raw += decoding.envelope(5, decoding.uint(1, 0))
            expected = decoding.reference(raw)
            actual = self.reader.decode(raw)
            self.assertEqual(actual, expected)
            _, encoded = self.encode(actual)
            self.assertEqual(encoded, decoding.canonical(expected))
            self.assertEqual(self.reader.decode(encoded), expected)

    def test_encoder_and_decoder_share_default_serde_admission(self):
        documents = [
            (b'1e9999', False), (b'1.7976931348623158e308', False),
            (b'1.7976931348623157e308', True), (b'0e99999999999999999999', True),
            (b'1e-99999999999999999999', True), (b'"1e9999"', True),
            (b'"\\ud800"', False), (b'{"a":1e9999,"a":0}', False),
            (b'[' * 127 + b'0' + b']' * 127, True),
            (b'[' * 128 + b'0' + b']' * 128, False),
        ]
        for raw, accepted in documents:
            value = decoding.empty(4)
            value['data'] = raw
            length, encoded = self.encode(value)
            decoded = self.reader.decode(decoding.envelope(4, decoding.blob(1, raw)))
            if accepted:
                self.assertEqual(encoded, decoding.canonical(value))
                self.assertEqual(decoded, value)
            else:
                self.assertEqual(length, 0x80000001)
                self.assertIsInstance(decoded, int)
                self.assertTrue(decoded & 0x80000000)


if __name__ == '__main__':
    unittest.main(verbosity=2)
