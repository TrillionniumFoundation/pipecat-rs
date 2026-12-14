"""Pipecat frame wire encoding executed entirely inside composed HIA modules."""
import json
import random
import struct
import unittest
from native import load_module, Buffer
from test_protobuf_native import varint
INVALID, SMALL = 0x80000001, 0x80000002

def uint(tag, value, present=False):
    return varint(tag * 8) + varint(value) if value or present else b''
def blob(tag, data):
    return varint(tag * 8 + 2) + varint(len(data)) + data if data else b''
def envelope(kind, body):
    return bytes([kind * 8 + 2]) + varint(len(body)) + body

class FrameEncodeNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/frame_encode')
    def call(self, name, args, capacity=4096):
        objects, native_args = [], []
        for arg in args:
            if isinstance(arg, (bytes, bytearray)):
                buf = Buffer(arg); objects.append((buf, bytes(arg)))
                native_args.extend((buf.ptr, buf.size))
            else: native_args.append(arg)
        out = Buffer(capacity, fill=0xCC)
        native_args.extend((out.ptr, out.size))
        result = getattr(self.lib, 'pc_frame_' + name + '_encode')(*native_args)
        for buf, original in objects:
            self.assertEqual(buf.bytes(), original); buf.assert_canaries()
        out.assert_canaries()
        if result >= 0x80000000:
            self.assertEqual(out.bytes(), b'\xcc' * capacity)
            return result, b''
        self.assertEqual(out.bytes()[result:], b'\xcc' * (capacity - result))
        return result, out.bytes()[:result]
    def test_text_interruption_and_default_goldens(self):
        expected = bytes([10, 9, 8, 1, 18, 1, 120, 26, 2, 104, 105])
        self.assertEqual(self.call('text', (1, b'x', b'hi')), (11, expected))
        self.assertEqual(self.call('interruption', (7, b'')), (4, b'\x2a\x02\x08\x07'))
        self.assertEqual(self.call('text', (0, b'', b'')), (2, b'\x0a\0'))
        self.assertEqual(self.call('interruption', (0, b'')), (2, b'\x2a\0'))
    def test_transcription_utf8_and_random_strings(self):
        rng = random.Random(813)
        texts = ['', '你好', 'Hello\0world', '🙂 café', '\n\r\t']
        for _ in range(400):
            ident = rng.getrandbits(64)
            values = [rng.choice(texts).encode() for _ in range(4)]
            body = uint(1, ident) + b''.join(blob(i + 2, v) for i, v in enumerate(values))
            expected = envelope(3, body)
            self.assertEqual(self.call('transcription', (ident, *values)), (len(expected), expected))
    def test_audio_preserves_pts_presence_and_full_u64(self):
        for pts in (None, 0, (1 << 64) - 1):
            for channels in (1, 2, 4):
                pcm = bytes(range(8 * channels)); name = '声音'.encode()
                body = uint(1, 2) + blob(2, name) + blob(3, pcm) + uint(4, 16000) + uint(5, channels)
                if pts is not None: body += uint(6, pts, True)
                expected = envelope(2, body)
                self.assertEqual(self.call('audio', (2, name, pcm, 16000, channels, pts is not None, pts or 0)), (len(expected), expected))
        self.assertEqual(self.call('audio', (0, b'', b'', 8000, 1, False, 999))[1], envelope(2, uint(4, 8000) + uint(5, 1)))
    def test_json_messages_keep_original_bytes(self):
        values = [None, True, False, 0, -3, 1.25, '你好', [], {}, {'a': [1, True, None], 'quote': '"\\'}]
        for value in values:
            raw = json.dumps(value, ensure_ascii=False).encode()
            expected = envelope(4, blob(1, raw))
            self.assertEqual(self.call('message', (raw,)), (len(expected), expected))
        for raw in (b'1e9999', b'1.7976931348623158e308'):
            self.assertEqual(self.call('message', (raw,))[0], INVALID)
        for raw in (b'1.7976931348623157e308', b'0e9999', b'1e-9999',
                    b' { "dup": 1, "dup": 2 } '):
            self.assertEqual(self.call('message', (raw,))[1], envelope(4, blob(1, raw)))
    def test_invalid_formats_utf8_json_and_capacity_are_atomic(self):
        for name, args in [('text', (1, b'\xff', b'ok')), ('text', (1, b'ok', b'\xed\xa0\x80')),
                           ('interruption', (0, b'\xc0\x80')),
                           ('transcription', (1, b'', b'', b'\xff', b'')),
                           ('audio', (0, b'', b'', 0, 1, False, 0)),
                           ('audio', (0, b'', b'', 8000, 0, False, 0)),
                           ('audio', (0, b'', b'123', 8000, 1, False, 0)),
                           ('audio', (0, b'', b'12', 8000, 2, False, 0))]:
            self.assertEqual(self.call(name, args)[0], INVALID)
        for raw in (b'', b'NaN', b'{', b'[1,]', b'"\\ud800"', b'01', b'true false'):
            self.assertEqual(self.call('message', (raw,))[0], INVALID, raw)
        valid = [('text', (1, b'n', b'text')), ('interruption', (5, b'x')),
                 ('audio', (1, b'', b'\0\0', 8000, 1, True, 0)),
                 ('transcription', (1, b'a', b'b', b'c', b'd')), ('message', (b'null',))]
        for name, args in valid:
            n, expected = self.call(name, args)
            self.assertEqual(self.call(name, args, n), (n, expected))
            self.assertEqual(self.call(name, args, n - 1)[0], SMALL)
        self.assertEqual(self.call('text', (1, b'n', b'x' * ((1 << 20) - 10)), 1 << 20)[0], SMALL)
    def test_composition_binds_all_native_dependency_sources(self):
        receipt = self.lib.hia_receipt
        self.assertEqual([row['module'] for row in receipt['inputs']],
                         ['protocol/protobuf', 'protocol/utf8', 'protocol/json',
                          'protocol/json_value', 'protocol/frame_encode'])
        claims = receipt['artifacts']['shared']['claims']
        self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used', 'c_codegen_used', 'rust_codegen_used', 'llvm_codegen_used', 'assembler_used'):
            self.assertFalse(claims[key])
    def test_utf8_range_bounds_and_partial_characters(self):
        lib = load_module('protocol/utf8')
        data = b'\xff' + '你好🙂'.encode() + b'\xff'
        buf = Buffer(data)
        for start in range(len(data) + 1):
            for stop in range(start, len(data) + 1):
                try:
                    data[start:stop].decode('utf-8'); expected = 0
                except UnicodeDecodeError:
                    expected = INVALID
                self.assertEqual(lib.pc_utf8_validate_range(buf.ptr, buf.size, start, stop), expected)
        for start, stop in ((1, 0), (0, len(data) + 1), (0, (1 << 64) - 1)):
            self.assertEqual(lib.pc_utf8_validate_range(buf.ptr, buf.size, start, stop), INVALID)
        buf.assert_canaries(); self.assertEqual(buf.bytes(), data)

if __name__ == '__main__':
    unittest.main(verbosity=2)
