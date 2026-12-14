"""Native provider clear/mark serialization against exact original wire bytes."""
import argparse
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import unittest
from native import Buffer, load_module

ROOT = Path(__file__).resolve().parents[2]
E, MAX = 0x80000000, 1 << 20
CONFIGS = [(0, 8000, 0), (1, 8000, 0), (2, 8000, 0), (2, 8000, 1),
           (3, 16000, 2), (3, 0xffffffff, 2), (4, 8000, 2), (4, 48000, 2)]


def reference(provider, stream, rate, encoding, limit, operation, name):
    if (provider > 4 or rate == 0 or (provider <= 2 and rate != 8000)
            or (provider <= 1 and encoding != 0) or (provider == 2 and encoding > 1)
            or (provider >= 3 and encoding != 2)):
        return E + 1
    if provider == 3:
        ident = ''
    else:
        if not stream:
            return E + 1
        try:
            ident = stream.decode('utf-8')
        except UnicodeDecodeError:
            return E + 8
    if operation not in (0, 1):
        return E + 1
    if operation == 0:
        values = [{'event': 'clear', 'streamSid': ident}, {'event': 'clearAudio', 'streamId': ident},
                  {'event': 'clear'}, {'action': 'clear'}, {'event': 'clear', 'stream_sid': ident}]
    else:
        if not name:
            return E + 1
        try:
            name = name.decode('utf-8')
        except UnicodeDecodeError:
            return E + 8
        if provider == 4:
            return E + 7
        values = [{'event': 'mark', 'streamSid': ident, 'mark': {'name': name}},
                  {'event': 'checkpoint', 'streamId': ident, 'name': name},
                  {'event': 'mark', 'mark': {'name': name}},
                  {'action': 'notify', 'payload': {'name': name}}]
    result = json.dumps(values[provider], ensure_ascii=False, separators=(',', ':'), sort_keys=True).encode()
    return E + 5 if len(result) > limit else result


class TelephonyControlNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/telephony_control')
        cls.original, cls.native_calls, cls.original_calls = None, 0, 0
        if os.environ.get('PIPECAT_TELEPHONY_CONTROL_ORACLE'):
            path = Path(os.environ['PIPECAT_TELEPHONY_CONTROL_ORACLE']).resolve()
            receipt = json.loads((path.parents[2] / 'oracle-build.json').read_text())
            sources = {'telephony': 'rust/crates/pipecat-protocol/src/telephony.rs',
                       'rtvi': 'rust/crates/pipecat-protocol/src/rtvi.rs',
                       'protocol': 'rust/crates/pipecat-protocol/src/lib.rs',
                       'g711': 'rust/crates/pipecat-audio/src/g711.rs',
                       'pcm': 'rust/crates/pipecat-audio/src/pcm.rs',
                       'lock': 'rust/Cargo.lock', 'bridge': 'hia/tests/telephony_control_oracle.rs'}
            if hashlib.sha256(path.read_bytes()).hexdigest() != receipt['library_sha256']:
                raise RuntimeError('Original library hash mismatch')
            for name, source in sources.items():
                if hashlib.sha256((ROOT / source).read_bytes()).hexdigest() != receipt['inputs'][name]:
                    raise RuntimeError('Original input hash mismatch: ' + name)
            cls.original = C.CDLL(str(path))
            fn = cls.original.pc_tel_control_original
            fn.argtypes = [C.c_uint32, C.c_void_p, C.c_uint64, C.c_uint32, C.c_uint32, C.c_uint64,
                           C.c_uint32, C.c_void_p, C.c_uint64, C.c_void_p, C.c_uint64]
            fn.restype = C.c_uint64

    def check(self, provider, rate, encoding, *, stream=b'stream', name=b'checkpoint',
              operation=1, limit=MAX, capacity=None):
        expected = reference(provider, stream, rate, encoding, limit, operation, name)
        capacity = min(MAX, max(64, len(expected) + 7)) if capacity is None and isinstance(expected, bytes) else (
            64 if capacity is None else capacity)
        ident, text, out = Buffer(stream), Buffer(name), Buffer(capacity, fill=0xCC)
        args = (provider, ident.ptr, ident.size, rate, encoding, limit, operation, text.ptr, text.size)
        wanted_len = expected if isinstance(expected, int) else len(expected)
        wanted = wanted_len if isinstance(expected, int) or len(expected) <= capacity else E + 6
        self.assertEqual(self.lib.pc_telephony_control_len(*args), wanted_len)
        actual = self.lib.pc_telephony_control_encode(*args, out.ptr, out.size)
        self.assertEqual(actual, wanted, (provider, rate, encoding, operation, stream[:64], name[:64]))
        self.assertEqual(out.bytes(), b'\xcc' * capacity if wanted & E else expected + b'\xcc' * (capacity - len(expected)))
        if self.original:
            other = Buffer(capacity, fill=0xCC)
            result = self.original.pc_tel_control_original(*args, other.ptr, other.size)
            self.assertEqual(result, actual)
            self.assertEqual(other.bytes(), out.bytes()); other.assert_canaries()
            type(self).original_calls += 1
        self.assertEqual(ident.bytes(), stream); self.assertEqual(text.bytes(), name)
        for buf in (ident, text, out):
            buf.assert_canaries()
        type(self).native_calls += 2
        return wanted_len

    def test_all_provider_messages_and_unicode_escaping(self):
        names = [b'x', b'\0\b\t\n\f\r"\\/', bytes(range(32)), '中文𝄞\u2028\U0010ffff'.encode(), b' ']
        for cfg in CONFIGS:
            for operation in (0, 1):
                for value in names:
                    self.check(*cfg, stream=value, name=value, operation=operation)
                self.check(*cfg, stream=b'\xff' if cfg[0] == 3 else b's', name=b'\xff', operation=operation)

    def test_configuration_and_error_precedence(self):
        for cfg in [(5, 8000, 0), (0xffffffff, 1, 0), (0, 0, 0), (0, 16000, 0),
                    (1, 8000, 1), (2, 8000, 2), (3, 8000, 0), (4, 8000, 1)]:
            self.assertEqual(self.check(*cfg, stream=b'\xff', name=b'', limit=0, capacity=0), E + 1)
        for cfg in CONFIGS:
            for stream in (b'', b'\xff', b'\xed\xa0\x80', b'\xc0\x80', b'\xf4\x90\x80\x80'):
                self.check(*cfg, stream=stream, name=b'', limit=0, capacity=0)
            for name in (b'', b'\xff', b'\xf0\x80\x80\x80', b'\xed\xbf\xbf'):
                self.check(*cfg, name=name, limit=0, capacity=0)
            for operation in (2, 0xffffffff):
                self.assertEqual(self.check(*cfg, operation=operation, name=b'\xff', limit=0, capacity=0), E + 1)
            self.check(*cfg, name=b'\xff', operation=0)

    def test_every_output_capacity(self):
        for cfg in CONFIGS:
            for operation in (0, 1):
                expected = reference(cfg[0], b'a"b', cfg[1], cfg[2], MAX, operation, b'c\0d')
                if isinstance(expected, bytes):
                    for size in range(len(expected) + 2):
                        self.check(*cfg, stream=b'a"b', name=b'c\0d', operation=operation, capacity=size)

    def test_exact_wire_limits_and_large_escaped_fields(self):
        for cfg in CONFIGS:
            for operation in (0, 1):
                expected = reference(cfg[0], b's', cfg[1], cfg[2], MAX, operation, b'n')
                if isinstance(expected, bytes):
                    for limit in (0, 1, len(expected)-1, len(expected), len(expected)+1, (1 << 64)-1):
                        self.check(*cfg, stream=b's', name=b'n', operation=operation, limit=limit)
        self.check(0, 8000, 0, name=b'\0' * MAX, limit=MAX, capacity=1)
        self.check(0, 8000, 0, name=b'\0' * MAX, limit=(1 << 64)-1, capacity=MAX)
        self.check(0, 8000, 0, stream=b'\0' * MAX, name=b'n', limit=(1 << 64)-1, capacity=MAX)
        self.check(2, 8000, 0, stream=b'\0' * MAX, name=b'n', limit=MAX, capacity=64)
        self.check(3, 16000, 2, stream=b'\xff' * MAX, operation=0, name=b'\xff')

    def test_deterministic_messages(self):
        rng = random.Random(620105)
        alphabet = ['a', 'Z', '\0', '\t', '\n', '"', '\\', '/', '界', 'é', '😀', '\u2028', '\U0010ffff']
        for _ in range(1500):
            cfg = rng.choice(CONFIGS)
            stream = ''.join(rng.choices(alphabet, k=rng.randrange(1, 45))).encode()
            name = ''.join(rng.choices(alphabet, k=rng.randrange(0, 55))).encode()
            self.check(*cfg, stream=stream, name=name, operation=rng.randrange(2),
                       limit=rng.choice((0, 40, 120, MAX)), capacity=rng.choice((0, 20, 128, 512)))

    def test_unaligned_buffers(self):
        for cfg in CONFIGS:
            p, r, e = cfg
            s, n = b's"\0', '名字'.encode()
            ident, name = Buffer(b'X'+s+b'Y'), Buffer(b'X'+n+b'Y')
            expected = reference(p, s, r, e, MAX, 0, n)
            out = Buffer(len(expected)+4, fill=0xCC)
            result = self.lib.pc_telephony_control_encode(p, C.c_void_p(ident.ptr.value+1), len(s), r, e, MAX,
                0, C.c_void_p(name.ptr.value+1), len(n), C.c_void_p(out.ptr.value+1), len(expected)+2)
            self.assertEqual(result, len(expected))
            self.assertEqual(out.bytes(), b'\xcc'+expected+b'\xcc'*3)
            for buf in (ident, name, out):
                buf.assert_canaries()

    def test_borrowed_guards_and_readonly_alias(self):
        src, name, out = Buffer(b'stream'), Buffer(b'name'), Buffer(100, fill=0xCC)
        fn = self.lib.pc_telephony_control_encode
        args = [0, src.ptr, src.size, 8000, 0, MAX, 1, name.ptr, name.size, out.ptr, out.size]
        for index, value, wanted in [(1, None, 2), (2, MAX+1, 1), (1, C.c_void_p((1<<64)-3), 3),
                                     (7, None, 2), (9, None, 2), (10, MAX+1, 1)]:
            changed = args.copy(); changed[index] = value
            self.assertEqual(fn(*changed) >> 32, wanted)
        for pointer, size in ((src.ptr, src.size), (name.ptr, name.size), (C.c_void_p(src.ptr.value+1), 2)):
            changed = args.copy(); changed[9:11] = pointer, size
            self.assertEqual(fn(*changed) >> 32, 4)
        self.assertEqual(out.bytes(), b'\xcc'*100)
        args[7:9] = src.ptr, src.size
        self.assertLess(fn(*args), E)
        for buf in (src, name, out):
            buf.assert_canaries()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--build-original-oracle', type=Path)
    parser.add_argument('--oracle-library', type=Path)
    parser.add_argument('--cargo', default='cargo')
    parser.add_argument('--rustc')
    parser.add_argument('--report', type=Path)
    args = parser.parse_args()
    if args.build_original_oracle:
        from build_telephony_oracle import build
        args.oracle_library = build(args.build_original_oracle, args.cargo, args.rustc,
                                   bridge=Path(__file__).with_name('telephony_control_oracle.rs'))
    if args.oracle_library:
        os.environ['PIPECAT_TELEPHONY_CONTROL_ORACLE'] = str(args.oracle_library.resolve())
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(TelephonyControlNativeTests))
    if args.report:
        cls = TelephonyControlNativeTests
        receipt = getattr(getattr(cls, 'lib', None), 'hia_receipt', {})
        args.report.write_text(json.dumps(dict(schema='pipecat.hia.telephony-control-test.v1',
            status='PASS' if result.wasSuccessful() and not result.skipped else 'FAIL',
            tests_run=result.testsRun, errors=len(result.errors), failures=len(result.failures), skipped=len(result.skipped),
            native_calls=getattr(cls, 'native_calls', 0), original_calls=getattr(cls, 'original_calls', 0),
            original_oracle_used=getattr(cls, 'original', None) is not None,
            source_sha256=receipt.get('source_sha256'), native_transport=False), indent=2)+'\n')
    return 0 if result.wasSuccessful() and not result.skipped else 1


if __name__ == '__main__':
    raise SystemExit(main())
