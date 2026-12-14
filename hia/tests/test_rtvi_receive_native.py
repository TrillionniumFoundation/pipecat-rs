"""Execute single and batched RTVI audio decoding in composed HIA."""
import argparse
import base64
import binascii
import ctypes as C
import json
import os
from pathlib import Path
import random
import struct
import unittest
from native import Buffer, load_module

INVALID, SMALL, LIMIT = 0x80000001, 0x80000002, 0x80000005
MAX = 1 << 20


def decode(wire, rate, channels):
    if not rate or not 1 <= channels <= 65535:
        return None
    try:
        result = base64.b64decode(wire, validate=True)
    except (binascii.Error, ValueError):
        return None
    if base64.b64encode(result) != wire or len(result) % (2 * channels):
        return None
    return result


class RtviReceiveNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/rtvi_receive')
        cls.original, cls.original_calls = None, 0
        if os.environ.get('PIPECAT_RTVI_RECEIVE_ORACLE'):
            cls.original = C.CDLL(os.environ['PIPECAT_RTVI_RECEIVE_ORACLE'])
            cls.original.pc_rtvi_decode_original.argtypes = [C.c_void_p, C.c_uint64,
                C.c_uint64, C.c_uint64, C.c_uint32, C.c_uint32, C.c_void_p, C.c_uint64]
            cls.original.pc_rtvi_decode_original.restype = C.c_uint64
            cls.original.pc_rtvi_batch_original.argtypes = [C.c_void_p, C.c_uint64,
                C.c_void_p, C.c_uint64, C.c_uint32, C.c_uint32,
                C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
            cls.original.pc_rtvi_batch_original.restype = C.c_uint64

    def single(self, wire, rate=8000, channels=1, start=0, length=None, capacity=None):
        length = len(wire) - start if length is None else length
        expected = decode(wire[start:start + length], rate, channels) if (
            start <= len(wire) and length <= len(wire) - start) else None
        capacity = capacity if capacity is not None else (32 if expected is None else min(MAX, len(expected) + 7))
        source, out = Buffer(wire), Buffer(capacity, fill=0xCC)
        status = self.lib.pc_rtvi_audio_decode_range(source.ptr, source.size, start, length,
                                                    rate, channels, out.ptr, out.size)
        size = self.lib.pc_rtvi_audio_decoded_range_len(source.ptr, source.size, start, length, rate, channels)
        self.assertEqual(size, INVALID if expected is None else len(expected))
        wanted = INVALID if expected is None else SMALL if len(expected) > capacity else len(expected)
        self.assertEqual(status, wanted)
        self.assertEqual(out.bytes(), b'\xcc' * capacity if status & 0x80000000 else expected + b'\xcc' * (capacity - len(expected)))
        if self.original:
            other = Buffer(capacity, fill=0xCC)
            actual = self.original.pc_rtvi_decode_original(source.ptr, source.size, start, length,
                                                           rate, channels, other.ptr, other.size)
            self.assertEqual(actual, status)
            self.assertEqual(other.bytes(), out.bytes())
            other.assert_canaries(); type(self).original_calls += 1
        if start == 0 and length == len(wire):
            whole = Buffer(capacity, fill=0xCC)
            self.assertEqual(self.lib.pc_rtvi_audio_decode(source.ptr, source.size, rate, channels,
                                                         whole.ptr, whole.size), status)
            self.assertEqual(self.lib.pc_rtvi_audio_decoded_len(source.ptr, source.size, rate, channels), size)
            self.assertEqual(whole.bytes(), out.bytes()); whole.assert_canaries()
        self.assertEqual(source.bytes(), wire)
        source.assert_canaries(); out.assert_canaries()
        return status

    def batch(self, wire, entries, rate=8000, channels=1, capacity=None, spans_capacity=None, index_raw=None):
        index_raw = b''.join(struct.pack('<QQ', *e) for e in entries) if index_raw is None else index_raw
        chunks = []
        valid = bool(rate) and 1 <= channels <= 65535 and len(index_raw) % 16 == 0
        if valid:
            for start, size in struct.iter_unpack('<QQ', index_raw):
                chunk = decode(wire[start:start+size], rate, channels) if start <= len(wire) and size <= len(wire)-start else None
                if chunk is None:
                    valid = False; break
                chunks.append(chunk)
        total = sum(map(len, chunks))
        capacity = capacity if capacity is not None else min(MAX, max(16, total + 5))
        spans_capacity = spans_capacity if spans_capacity is not None else min(MAX, len(index_raw) + 7)
        source, index = Buffer(wire), Buffer(index_raw)
        out, spans = Buffer(capacity, fill=0xCC), Buffer(spans_capacity, fill=0xCC)
        wanted_len = INVALID if not valid else LIMIT if total > MAX else total
        wanted = wanted_len if wanted_len & 0x80000000 else SMALL if (
            total > capacity or len(index_raw) > spans_capacity) else total
        result = self.lib.pc_rtvi_audio_batch_decode(source.ptr, source.size, index.ptr, index.size,
            rate, channels, out.ptr, out.size, spans.ptr, spans.size)
        self.assertEqual(self.lib.pc_rtvi_audio_batch_len(source.ptr, source.size, index.ptr, index.size,
                                                        rate, channels), wanted_len)
        self.assertEqual(result, wanted)
        if result & 0x80000000:
            self.assertEqual(out.bytes(), b'\xcc' * capacity)
            self.assertEqual(spans.bytes(), b'\xcc' * spans_capacity)
        else:
            self.assertEqual(out.bytes(), b''.join(chunks) + b'\xcc' * (capacity - total))
            offset, expected = 0, bytearray()
            for chunk in chunks:
                expected.extend(struct.pack('<QQ', offset, len(chunk))); offset += len(chunk)
            self.assertEqual(spans.bytes(), bytes(expected) + b'\xcc' * (spans_capacity - len(expected)))
        if self.original:
            other_out, other_spans = Buffer(capacity, fill=0xCC), Buffer(spans_capacity, fill=0xCC)
            actual = self.original.pc_rtvi_batch_original(source.ptr, source.size, index.ptr, index.size,
                rate, channels, other_out.ptr, other_out.size, other_spans.ptr, other_spans.size)
            self.assertEqual(actual, result)
            self.assertEqual(other_out.bytes(), out.bytes())
            self.assertEqual(other_spans.bytes(), spans.bytes())
            other_out.assert_canaries(); other_spans.assert_canaries(); type(self).original_calls += 1
        self.assertEqual(source.bytes(), wire); self.assertEqual(index.bytes(), index_raw)
        for buf in (source, index, out, spans): buf.assert_canaries()
        return result

    def test_all_formats_padding_and_boundaries(self):
        for channels in (1, 2, 3, 32767, 32768, 65535):
            for rate in (1, 8000, 0xFFFFFFFF):
                self.single(b'', rate, channels)
                self.single(base64.b64encode(bytes(2 * channels)), rate, channels)
        for count in range(20):
            self.single(base64.b64encode(bytes(range(2 * count))))
        self.single(base64.b64encode(bytes(range(256))))

    def test_random_single_selected_ranges(self):
        rng = random.Random(661503)
        for _ in range(1200):
            channels = rng.choice((1, 2, 4, 8))
            raw = rng.randbytes(2 * channels * rng.randrange(80))
            wire = base64.b64encode(raw)
            prefix, suffix = rng.randbytes(rng.randrange(15)), b'\xff!suffix'
            self.single(prefix + wire + suffix, rng.choice((1, 8000, 16000, 48000)), channels,
                        len(prefix), len(wire))

    def test_invalid_records_and_atomic_capacity(self):
        for wire in (b'A', b'AAA', b'AA', b'Zh==', b'Zm9=', b'AA==', b'Zm9v', b'\xffAAA',
                     b'AA=A', b'====', b'AAA=\n', b'AAA=AAA=', b'AAA_', b'AAAA!AAA',
                     b'AAAA' * 100 + b'AAAA\x00AAA'):
            self.assertEqual(self.single(wire), INVALID)
        for rate, channels in ((0, 1), (1, 0), (1, 65536), (1, 0xFFFFFFFF)):
            self.assertEqual(self.single(b'', rate, channels), INVALID)
        for start, length in ((9, 0), ((1 << 64)-1, 0), (1, (1 << 64)-1), (1, 8)):
            self.assertEqual(self.single(b'!AAA=?', start=start, length=length), INVALID)
        for capacity in (0, 1, 2):
            self.assertEqual(self.single(b'AAA=', capacity=capacity), SMALL if capacity < 2 else 2)

    def test_batch_order_and_deterministic_records(self):
        rng = random.Random(66809)
        for _ in range(500):
            channels = rng.choice((1, 2, 4))
            wire, entries = bytearray(b'\xffprefix'), []
            for _ in range(rng.randrange(18)):
                raw = rng.randbytes(2 * channels * rng.randrange(30))
                encoded = base64.b64encode(raw)
                entries.append((len(wire), len(encoded)))
                wire.extend(encoded + b'\xffseparator')
            rng.shuffle(entries)
            if entries and rng.randrange(2): entries.extend(entries[:2])
            self.batch(bytes(wire), entries, channels=channels)
        self.batch(b'AAA=', [(0, 4), (0, 4), (0, 0)])
        self.batch(b'', [])

    def test_batch_atomic_refusals(self):
        wire = b'AAA=AAAAAAAAinvalid'
        entries = [(0, 4), (4, 8)]
        for output_size, table_size in ((0, 32), (7, 32), (8, 0), (8, 31), (8, 32)):
            self.batch(wire, entries, capacity=output_size, spans_capacity=table_size)
        for entry in ((12, 7), (0, 3), (0, 8), (99, 0), ((1 << 64)-1, 4), (1, (1 << 64)-1)):
            self.assertEqual(self.batch(wire, entries + [entry], capacity=1, spans_capacity=1), INVALID)
        for invalid_table in (b'x', bytes(15), bytes(17)):
            self.assertEqual(self.batch(wire, [], index_raw=invalid_table), INVALID)
        for rate, channels in ((0, 1), (1, 0), (1, 65536)):
            self.assertEqual(self.batch(b'', [], rate, channels), INVALID)

    def test_input_and_output_resource_limits(self):
        wire = b'AAAA' * (MAX // 4)
        self.assertEqual(self.single(wire), 3 * MAX // 4)
        self.assertEqual(self.batch(wire, [(0, MAX), (0, MAX)]), LIMIT)
        self.assertEqual(self.batch(wire, [(0, MAX), (0, MAX), (1, 3)]), INVALID)
        self.assertEqual(self.batch(b'', [(0, 0)] * (MAX // 16), capacity=0, spans_capacity=MAX), 0)

    def test_borrowed_guards(self):
        source, index, out, spans = Buffer(b'AAA='), Buffer(struct.pack('<QQ', 0, 4)), Buffer(32, fill=0xCC), Buffer(32, fill=0xCC)
        fn = self.lib.pc_rtvi_audio_batch_decode
        self.assertEqual(fn(None, 4, index.ptr, index.size, 8000, 1, out.ptr, out.size, spans.ptr, spans.size) >> 32, 2)
        self.assertEqual(fn(source.ptr, MAX+1, index.ptr, index.size, 8000, 1, out.ptr, out.size, spans.ptr, spans.size) >> 32, 1)
        self.assertEqual(fn(source.ptr, source.size, index.ptr, index.size, 8000, 1, index.ptr, index.size, spans.ptr, spans.size) >> 32, 4)
        self.assertEqual(fn(source.ptr, source.size, index.ptr, index.size, 8000, 1, out.ptr, out.size, out.ptr, out.size) >> 32, 4)
        self.assertEqual(fn(C.c_void_p((1 << 64)-2), 4, index.ptr, index.size, 8000, 1, out.ptr, out.size, spans.ptr, spans.size) >> 32, 3)
        self.assertEqual(out.bytes(), b'\xcc' * 32); self.assertEqual(spans.bytes(), b'\xcc' * 32)
        for buf in (source, index, out, spans): buf.assert_canaries()

    def test_encode_decode_roundtrip(self):
        encoder = load_module('protocol/rtvi_audio')
        rng = random.Random(661181)
        for _ in range(160):
            channels = rng.choice((1, 2, 4))
            pcm = rng.randbytes(2 * channels * rng.randrange(40))
            source, wire = Buffer(pcm), Buffer(2048, fill=0xCC)
            count = encoder.pc_rtvi_raw_audio_encode(source.ptr, source.size, 16000, channels,
                                                      rng.getrandbits(64), wire.ptr, wire.size)
            self.assertLess(count, 0x80000000)
            data = json.loads(wire.bytes()[:count])['data']
            self.assertEqual(self.single(data['base64Audio'].encode(), data['sampleRate'], data['numChannels']), len(pcm))
            source.assert_canaries(); wire.assert_canaries()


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
        args.oracle_library = build(args.build_original_oracle, args.cargo, args.rustc,
                                   bridge=Path(__file__).with_name('rtvi_receive_oracle.rs'), profile='receive')
    if args.oracle_library:
        os.environ['PIPECAT_RTVI_RECEIVE_ORACLE'] = str(args.oracle_library.resolve())
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(RtviReceiveNativeTests))
    if args.report:
        receipt = getattr(getattr(RtviReceiveNativeTests, 'lib', None), 'hia_receipt', {})
        report = dict(schema='pipecat.hia.rtvi-receive-test.v1',status='PASS' if result.wasSuccessful() else 'FAIL',
            tests_run=result.testsRun,errors=len(result.errors),failures=len(result.failures),skipped=len(result.skipped),
            original_oracle_used=RtviReceiveNativeTests.original is not None,
            original_oracle_calls=RtviReceiveNativeTests.original_calls,source_sha256=receipt.get('source_sha256'),
            inputs=receipt.get('inputs'),whole_rtvi_rewritten=False)
        args.report.write_text(json.dumps(report,indent=2)+'\n')
    return 0 if result.wasSuccessful() else 1


if __name__ == '__main__':
    raise SystemExit(main())
