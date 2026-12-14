"""Native protobuf primitives against independently constructed wire values."""
import random
import struct
import unittest
from native import load_module, Buffer
INVALID, SMALL = 0x80000001, 0x80000002

def varint(value):
    out = bytearray()
    while value >= 128:
        out.append((value & 127) | 128)
        value >>= 7
    out.append(value)
    return bytes(out)

def key(tag, wire):
    return varint(tag * 8 + wire)

class ProtobufNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/protobuf')
    def scan(self, raw, capacity=None):
        src = Buffer(raw)
        count = self.lib.pc_protobuf_validate(src.ptr, src.size)
        cap = max(32, len(raw) * 16) if capacity is None else capacity
        cap = min(1 << 20, cap)
        out = Buffer(cap, fill=0xCC)
        result = self.lib.pc_protobuf_scan(src.ptr, src.size, out.ptr, out.size)
        self.assertEqual(src.bytes(), raw)
        src.assert_canaries(); out.assert_canaries()
        if result >= 0x80000000:
            self.assertEqual(out.bytes(), b'\xcc' * cap)
            return count, result, []
        self.assertEqual(count, result)
        self.assertEqual(out.bytes()[result * 32:], b'\xcc' * (cap - result * 32))
        rows = list(struct.iter_unpack('<QQQQ', out.bytes()[:result * 32]))
        return count, result, rows
    def test_varint_boundaries_and_random_u64(self):
        rng = random.Random(5003)
        values = [0, 1, 127, 128, 129, 255, 256, (1 << 64) - 1]
        values += [(1 << bit) + delta for bit in range(1, 64) for delta in (-1, 0, 1)]
        values += [rng.getrandbits(64) for _ in range(10000)]
        for value in values:
            expected = varint(value)
            out = Buffer(10, fill=0xCC)
            length = self.lib.pc_pb_varint_encode(value, out.ptr, out.size)
            self.assertEqual(length, len(expected))
            self.assertEqual(out.bytes(), expected + b'\xcc' * (10 - length))
            self.assertEqual(self.lib.pc_pb_varint_size(value), len(expected))
            src, decoded = Buffer(expected + b'tail'), Buffer(16, fill=0xCC)
            self.assertEqual(self.lib.pc_pb_varint_decode(src.ptr, src.size, decoded.ptr, decoded.size), length)
            self.assertEqual(decoded.bytes(), struct.pack('<Q', value) + b'\xcc' * 8)
            out.assert_canaries(); decoded.assert_canaries(); src.assert_canaries()
    def test_varint_invalid_and_capacity_atomicity(self):
        for raw in (b'', b'\x80', b'\x80' * 9, b'\x80' * 10, b'\xff' * 9 + b'\x02', b'\xff' * 11):
            src, out = Buffer(raw), Buffer(8, fill=0xCC)
            self.assertEqual(self.lib.pc_pb_varint_decode(src.ptr, src.size, out.ptr, 8), INVALID, raw)
            self.assertEqual(out.bytes(), b'\xcc' * 8)
        src, out = Buffer(b'\x80' * 9 + b'\0'), Buffer(8, fill=0xCC)
        self.assertEqual(self.lib.pc_pb_varint_decode(src.ptr, src.size, out.ptr, 8), 10)
        self.assertEqual(out.bytes(), b'\0' * 8)
        for value in (0, 128, 1 << 63, (1 << 64) - 1):
            out = Buffer(len(varint(value)) - 1, fill=0xCC)
            self.assertEqual(self.lib.pc_pb_varint_encode(value, out.ptr, out.size), SMALL)
            self.assertEqual(out.bytes(), b'\xcc' * out.size)
    def test_original_frame_golden_tags(self):
        text = bytes([10, 9, 8, 1, 18, 1, ord('x'), 26, 2, ord('h'), ord('i')])
        self.assertEqual(self.scan(text)[2], [(1, 2, 2, 9)])
        self.assertEqual(self.scan(text[2:])[2], [(1, 0, 1, 0), (2, 2, 4, 1), (3, 2, 7, 2)])
        self.assertEqual(self.scan(bytes([42, 2, 8, 7]))[2], [(5, 2, 2, 2)])
        for pts in (None, 0, (1 << 64) - 1):
            inner = key(4, 0) + varint(16000) + key(5, 0) + varint(1)
            if pts is not None: inner += key(6, 0) + varint(pts)
            rows = self.scan(inner)[2]
            self.assertEqual(rows[:2], [(4, 0, 16000, 0), (5, 0, 1, 0)])
            self.assertEqual(rows[2:], [] if pts is None else [(6, 0, pts, 0)])
    def test_constructed_random_fields(self):
        rng = random.Random(67)
        for _ in range(400):
            raw, expected = bytearray(), []
            for _ in range(rng.randrange(1, 30)):
                tag, wire = rng.randrange(1, 1 << 29), rng.choice((0, 1, 2, 5))
                raw.extend(key(tag, wire))
                if wire == 0:
                    value = rng.getrandbits(64)
                    raw.extend(varint(value)); expected.append((tag, wire, value, 0))
                elif wire in (1, 5):
                    width = 8 if wire == 1 else 4
                    value = rng.getrandbits(width * 8)
                    raw.extend(value.to_bytes(width, 'little')); expected.append((tag, wire, value, width))
                else:
                    data = rng.randbytes(rng.randrange(200))
                    raw.extend(varint(len(data)))
                    expected.append((tag, wire, len(raw), len(data))); raw.extend(data)
            self.assertEqual(self.scan(bytes(raw))[2], expected)
    def test_groups_matching_end_and_depth_budget(self):
        self.assertEqual(self.scan(b'\x0b\x10\x07\x0c')[2], [(1, 3, 1, 2)])
        self.assertEqual(self.scan(b'\x0b\x13\x1a\x00\x14\x0c')[2], [(1, 3, 1, 4)])
        valid = b'\x0b' * 127 + b'\x0c' * 127
        self.assertEqual(self.scan(valid)[0], 1)
        self.assertEqual(self.scan(b'\x0b' * 128 + b'\x0c' * 128)[0], INVALID)
        for raw in (b'\x0b', b'\x0c', b'\x0b\x14', b'\x0b\x10\x80\x0c'):
            self.assertEqual(self.scan(raw)[0], INVALID, raw)
    def test_malformed_and_small_capacity_do_not_mutate(self):
        malformed = (b'\0', b'\x06', b'\x0e', b'\x0f', b'\x80', b'\xff' * 11,
                     b'\x09' + b'x' * 7, b'\x0d' + b'x' * 3, b'\x0a\xff',
                     b'\x0a\x05hi', b'\x0a' + varint((1 << 64) - 1), key(1 << 29, 0) + b'\0')
        for data in malformed:
            self.assertEqual(self.scan(data)[0:2], (INVALID, INVALID), data)
            self.assertEqual(self.scan(b'\x08\x01' * 200 + data)[0:2], (INVALID, INVALID))
        self.assertEqual(self.scan(b'\x08\x01', 31)[0:2], (1, SMALL))
        self.assertEqual(self.scan(b'', 0), (0, 0, []))
    def test_extent_alias_and_null_guards(self):
        src, out = Buffer(b'\x08\x01'), Buffer(32, fill=0xCC)
        self.assertEqual(self.lib.pc_protobuf_scan(src.ptr, 2, src.ptr, 2), 4 << 32)
        self.assertEqual(self.lib.pc_protobuf_validate(None, 1), 2 << 32)
        self.assertEqual(self.lib.pc_protobuf_validate(None, (1 << 20) + 1), 1 << 32)
        self.assertEqual(self.lib.pc_protobuf_scan(None, 0, None, 0), 0)
        self.assertEqual(out.bytes(), b'\xcc' * 32)
        src.assert_canaries(); out.assert_canaries()

if __name__ == '__main__':
    unittest.main(verbosity=2)
