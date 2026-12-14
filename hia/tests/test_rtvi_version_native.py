"""Exact original RTVI version negotiation executed as HIA machine code."""
import argparse
import ctypes as C
import json
import os
from pathlib import Path
import random
import struct
import unittest
from native import Buffer, load_module

INVALID, SMALL, MAX = 0x80000001, 0x80000002, 1 << 20


def reference(raw, present):
    if present not in (0, 1): return None
    try: version = raw.decode('utf-8') if present else None
    except UnicodeDecodeError: return None
    parsed = None
    if version is not None:
        parts = version.split('.')
        if len(parts) == 3 and all(p and all('0' <= c <= '9' for c in p) for p in parts):
            normalized = [p.lstrip('0') or '0' for p in parts]
            if all(len(p) <= 10 for p in normalized):
                values = list(map(int, normalized))
                if all(v <= 0xFFFFFFFF for v in values): parsed = values
    if parsed is not None and parsed[0] == 1:
        return raw, b'', (1, 0, len(raw), 0)
    if parsed is not None and parsed[0] == 2:
        return b'2.2.0', b'', (0, 0, 5, 0)
    if not version:
        warning = 'Client version unknown.'
    elif parsed is None:
        warning = f'Invalid client version format ({version}).'
    else:
        warning = f'RTVI version {version} is not compatible with server protocol 2.2.0.'
    warning = (warning + ' Compatibility issues may occur.').encode()
    return b'2.2.0', warning, (0, 1, 5, len(warning))


class RtviVersionNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/rtvi_version')
        cls.original, cls.original_calls = None, 0
        if os.environ.get('PIPECAT_RTVI_VERSION_ORACLE'):
            cls.original = C.CDLL(os.environ['PIPECAT_RTVI_VERSION_ORACLE'])
            cls.original.pc_rtvi_version_original.argtypes = [C.c_void_p, C.c_uint64, C.c_uint32,
                C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
            cls.original.pc_rtvi_version_original.restype = C.c_uint64
            cls.original.pc_rtvi_version_original_measure.argtypes = [C.c_void_p, C.c_uint64,
                C.c_uint32, C.c_void_p, C.c_uint64]
            cls.original.pc_rtvi_version_original_measure.restype = C.c_uint64

    def check(self, raw, present=1, capacities=None):
        value = reference(raw, present)
        sizes = capacities if capacities is not None else (8 if value is None else min(MAX, len(value[0])+5),
            8 if value is None else min(MAX, len(value[1])+5), 39)
        source, a, w, m = Buffer(raw), Buffer(sizes[0], fill=0xCC), Buffer(sizes[1], fill=0xCC), Buffer(sizes[2], fill=0xCC)
        expected = INVALID if value is None else SMALL if sizes[0] < len(value[0]) or sizes[1] < len(value[1]) or sizes[2] < 32 else 0
        result = self.lib.pc_rtvi_version_negotiate(source.ptr, source.size, present,
            a.ptr, a.size, w.ptr, w.size, m.ptr, m.size)
        self.assertEqual(result, expected, raw[:64])
        if result:
            for buf in (a, w, m): self.assertEqual(buf.bytes(), b'\xcc' * buf.size)
        else:
            self.assertEqual(a.bytes(), value[0] + b'\xcc' * (a.size-len(value[0])))
            self.assertEqual(w.bytes(), value[1] + b'\xcc' * (w.size-len(value[1])))
            self.assertEqual(m.bytes(), struct.pack('<QQQQ', *value[2]) + b'\xcc' * (m.size-32))
        measured = Buffer(sizes[2], fill=0xCC)
        measure_status = self.lib.pc_rtvi_version_measure(source.ptr, source.size, present, measured.ptr, measured.size)
        self.assertEqual(measure_status, INVALID if value is None else SMALL if measured.size < 32 else 0)
        self.assertEqual(measured.bytes(), b'\xcc' * measured.size if measure_status else
                         struct.pack('<QQQQ', *value[2]) + b'\xcc' * (measured.size-32))
        if self.original:
            oa, ow, om, omt = (Buffer(n, fill=0xCC) for n in (*sizes, sizes[2]))
            status = self.original.pc_rtvi_version_original(source.ptr, source.size, present,
                oa.ptr, oa.size, ow.ptr, ow.size, om.ptr, om.size)
            self.assertEqual(status, result)
            self.assertEqual((oa.bytes(),ow.bytes(),om.bytes()),(a.bytes(),w.bytes(),m.bytes()))
            self.assertEqual(self.original.pc_rtvi_version_original_measure(source.ptr, source.size,
                present, omt.ptr, omt.size), measure_status)
            self.assertEqual(omt.bytes(), measured.bytes())
            for buf in (oa,ow,om,omt): buf.assert_canaries()
            type(self).original_calls += 2
        self.assertEqual(source.bytes(),raw)
        for buf in (source,a,w,m,measured): buf.assert_canaries()
        return result

    def test_original_version_profiles(self):
        for raw in (b'', b'1.0.0', b'1.999.888', b'2.0.0', b'2.999.888', b'3.0.0', b'0.0.0',
                    b'001.0002.0003', b'0002.0.0', b'01.01.01', b'2', b'2.2', b'2.2.0.0',
                    b'.2.0', b'2..0', b'2.2.', b'+2.2.0', b'-1.0.0', b'2.2.0 ',
                    b' 2.2.0', b'2.2.0\n', b'2.2.0\0', '版本😀'.encode(), '２.２.０'.encode()):
            self.assertEqual(self.check(raw), 0)
        self.check(b'', 0)
        self.check(b'ignored\xffdata', 0)

    def test_component_u32_bounds_and_leading_zeros(self):
        for part in (0, 1, 2, 3, 4294967294, 4294967295, 4294967296, 4294967297, 18446744073709551615):
            for position in range(3):
                for zeros in (0, 1, 40):
                    pieces = [b'2', b'2', b'0']
                    pieces[position] = b'0' * zeros + str(part).encode()
                    self.check(b'.'.join(pieces))

    def test_all_byte_substitutions(self):
        for position in range(5):
            for byte in range(256):
                raw = bytearray(b'2.2.0'); raw[position] = byte
                self.check(bytes(raw))
        for raw in (b'\xc0\x80', b'\xed\xa0\x80', b'\xf4\x90\x80\x80', b'\xe2\x82'):
            self.assertEqual(self.check(raw), INVALID)
        for present in (2, 3, 0xFFFFFFFF):
            self.assertEqual(self.check(b'2.2.0', present), INVALID)

    def test_random_valid_and_invalid_versions(self):
        rng = random.Random(20261214)
        for _ in range(1600):
            parts = [rng.choice((1, 2, rng.getrandbits(33))), rng.getrandbits(33), rng.getrandbits(33)]
            self.check(b'.'.join(b'0' * rng.randrange(5) + str(v).encode() for v in parts))
        alphabet = '0123456789.+- eE\n\0中文😀'
        for _ in range(1600):
            self.check(''.join(rng.choice(alphabet) for _ in range(rng.randrange(40))).encode())

    def test_all_outputs_are_atomic_on_capacity_refusal(self):
        for raw in (b'1.2.3', b'2.2.0', b'', b'bad-version', b'9.8.7'):
            value = reference(raw, 1)
            needed = (len(value[0]), len(value[1]), 32)
            self.assertEqual(self.check(raw, capacities=needed), 0)
            for which in range(3):
                if needed[which]:
                    capacities = list(needed); capacities[which] -= 1
                    self.assertEqual(self.check(raw, capacities=tuple(capacities)), SMALL)
            for size in range(32):
                self.assertEqual(self.check(raw, capacities=(needed[0], needed[1], size)), SMALL)

    def test_full_extent_and_warning_expansion(self):
        self.assertEqual(self.check(b'0' * (MAX - 5) + b'1.0.0'), 0)
        self.assertEqual(self.check(b'0' * (MAX - 5) + b'2.0.0'), 0)
        self.assertEqual(self.check(b'9' * MAX), SMALL)
        self.assertEqual(self.check(b'x' * MAX), SMALL)

    def test_foreign_buffer_guards(self):
        source, a, w, m = Buffer(b'2.2.0'), Buffer(32, fill=0xCC), Buffer(128, fill=0xCC), Buffer(32, fill=0xCC)
        fn = self.lib.pc_rtvi_version_negotiate
        self.assertEqual(fn(None, 1, 1, a.ptr, a.size, w.ptr, w.size, m.ptr, m.size) >> 32, 2)
        self.assertEqual(fn(source.ptr, MAX+1, 1, a.ptr, a.size, w.ptr, w.size, m.ptr, m.size) >> 32, 1)
        self.assertEqual(fn(source.ptr, source.size, 1, a.ptr, a.size, w.ptr, w.size, a.ptr, a.size) >> 32, 4)
        self.assertEqual(fn(source.ptr, source.size, 1, source.ptr, source.size, w.ptr, w.size, m.ptr, m.size) >> 32, 4)
        for buf in (a,w,m): self.assertEqual(buf.bytes(),b'\xcc'*buf.size);buf.assert_canaries()
        source.assert_canaries()


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--build-original-oracle',type=Path)
    parser.add_argument('--oracle-library',type=Path)
    parser.add_argument('--cargo',default='cargo')
    parser.add_argument('--rustc')
    parser.add_argument('--report',type=Path)
    args=parser.parse_args()
    if args.build_original_oracle:
        from build_rtvi_audio_oracle import build
        args.oracle_library=build(args.build_original_oracle,args.cargo,args.rustc,
            bridge=Path(__file__).with_name('rtvi_version_oracle.rs'),profile='version')
    if args.oracle_library:os.environ['PIPECAT_RTVI_VERSION_ORACLE']=str(args.oracle_library.resolve())
    result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(RtviVersionNativeTests))
    if args.report:
        receipt=getattr(getattr(RtviVersionNativeTests,'lib',None),'hia_receipt',{})
        report=dict(schema='pipecat.hia.rtvi-version-test.v1',status='PASS' if result.wasSuccessful() else 'FAIL',
            tests_run=result.testsRun,errors=len(result.errors),failures=len(result.failures),skipped=len(result.skipped),
            original_oracle_used=RtviVersionNativeTests.original is not None,original_oracle_calls=RtviVersionNativeTests.original_calls,
            source_sha256=receipt.get('source_sha256'),inputs=receipt.get('inputs'),whole_rtvi_rewritten=False)
        args.report.write_text(json.dumps(report,indent=2)+'\n')
    return 0 if result.wasSuccessful() else 1


if __name__=='__main__':raise SystemExit(main())
