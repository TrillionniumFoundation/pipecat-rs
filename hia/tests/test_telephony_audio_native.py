"""Native telephony audio wires, independently fixture-backed and Rust-compared."""
import argparse
import base64
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import struct
import unittest
from native import Buffer, load_module
from test_telephony_control_native import CONFIGS, reference as control_reference

ROOT = Path(__file__).resolve().parents[2]
E, MAX = 0x80000000, 1 << 20
TABLES = [(ROOT / ('rust/crates/pipecat-audio/tests/fixtures/' + name + '-encode.bin')).read_bytes()
          for name in ('ulaw', 'alaw')]


def reference(provider, stream, rate, encoding, limit, data, mode, input_encoding, input_rate, channels):
    config = control_reference(provider, stream, rate, encoding, (1 << 64)-1, 0, b'')
    if isinstance(config, int):
        return config
    if mode == 1:
        if len(data) % 2:
            return E + 4
    elif input_encoding != encoding or channels != 1:
        return E + 2
    if input_rate != rate:
        return E + 3
    if mode == 1 and encoding < 2:
        data = bytes(TABLES[encoding][v + 32768] for (v,) in struct.iter_unpack('<h', data))
    if len(data) > limit:
        return E + 5
    if not data:
        return b''
    if encoding == 2 and len(data) % 2:
        return E + 4
    if provider == 3:
        return data
    ident = stream.decode()
    media = {'payload': base64.b64encode(data).decode()}
    if provider == 0:
        value = {'event': 'media', 'streamSid': ident, 'media': media}
    elif provider == 1:
        value = {'event': 'playAudio', 'streamId': ident,
                 'media': dict(media, contentType='audio/x-mulaw', sampleRate=rate)}
    elif provider == 2:
        value = {'event': 'media', 'media': media}
    else:
        value = {'event': 'media', 'stream_sid': ident, 'media': media}
    result = json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':')).encode()
    return E + 5 if len(result) > limit else result


class TelephonyAudioNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/telephony_audio')
        cls.original, cls.native_calls, cls.original_calls = None, 0, 0
        if os.environ.get('PIPECAT_TELEPHONY_AUDIO_ORACLE'):
            path = Path(os.environ['PIPECAT_TELEPHONY_AUDIO_ORACLE']).resolve()
            receipt = json.loads((path.parents[2] / 'oracle-build.json').read_text())
            sources = {'telephony': 'rust/crates/pipecat-protocol/src/telephony.rs',
                       'rtvi': 'rust/crates/pipecat-protocol/src/rtvi.rs',
                       'protocol': 'rust/crates/pipecat-protocol/src/lib.rs',
                       'g711': 'rust/crates/pipecat-audio/src/g711.rs',
                       'pcm': 'rust/crates/pipecat-audio/src/pcm.rs',
                       'lock': 'rust/Cargo.lock', 'bridge': 'hia/tests/telephony_audio_oracle.rs'}
            if hashlib.sha256(path.read_bytes()).hexdigest() != receipt['library_sha256']:
                raise RuntimeError('Original artifact hash mismatch')
            for name, source in sources.items():
                if hashlib.sha256((ROOT / source).read_bytes()).hexdigest() != receipt['inputs'][name]:
                    raise RuntimeError('Original input hash mismatch: ' + name)
            cls.original = C.CDLL(str(path))
            fn = cls.original.pc_tel_audio_original
            fn.argtypes = [C.c_uint32, C.c_void_p, C.c_uint64, C.c_uint32, C.c_uint32, C.c_uint64,
                           C.c_void_p, C.c_uint64] + [C.c_uint32]*4 + [C.c_void_p, C.c_uint64]
            fn.restype = C.c_uint64

    def check(self, cfg, data, *, mode=0, stream=b'stream', limit=MAX, input_encoding=None,
              input_rate=None, channels=1, capacity=None):
        provider, rate, encoding = cfg
        ie = encoding if input_encoding is None else input_encoding
        ir = rate if input_rate is None else input_rate
        expected = reference(provider, stream, rate, encoding, limit, data, mode, ie, ir, channels)
        if capacity is None:
            capacity = min(MAX, max(64, len(expected)+5)) if isinstance(expected, bytes) else 64
        ident, source, out = Buffer(stream), Buffer(data), Buffer(capacity, fill=0xCC)
        common = (provider, ident.ptr, ident.size, rate, encoding, limit, source.ptr, source.size)
        args = common + ((ir,) if mode else (ie, ir, channels))
        stem = 'pc_telephony_pcm16_' if mode else 'pc_telephony_audio_'
        wanted_len = expected if isinstance(expected, int) else len(expected)
        wanted = wanted_len if isinstance(expected, int) or len(expected) <= capacity else E+6
        self.assertEqual(getattr(self.lib, stem+'len')(*args), wanted_len)
        actual = getattr(self.lib, stem+'encode')(*args, out.ptr, out.size)
        self.assertEqual(actual, wanted, (cfg, len(data), mode, ie, ir, channels, limit, capacity))
        self.assertEqual(out.bytes(), b'\xcc'*capacity if wanted & E else expected+b'\xcc'*(capacity-len(expected)))
        if self.original:
            other = Buffer(capacity, fill=0xCC)
            result = self.original.pc_tel_audio_original(*common, mode, ie, ir, channels, other.ptr, other.size)
            self.assertEqual(result, actual)
            self.assertEqual(other.bytes(), out.bytes()); other.assert_canaries()
            type(self).original_calls += 1
        self.assertEqual(source.bytes(), data); self.assertEqual(ident.bytes(), stream)
        for buf in (ident, source, out):
            buf.assert_canaries()
        type(self).native_calls += 2
        return wanted_len

    def test_exhaustive_pcm_samples_and_encoded_codes(self):
        samples = struct.pack('<65536h', *range(-32768, 32768))
        for cfg in (CONFIGS[0], CONFIGS[3], CONFIGS[4], CONFIGS[6]):
            self.check(cfg, samples, mode=1)
        for cfg in CONFIGS:
            self.check(cfg, bytes(range(256)))

    def test_provider_wires_padding_and_escaped_ids(self):
        for cfg in CONFIGS:
            for mode in (0, 1):
                for count in range(18):
                    self.check(cfg, bytes(range(count)), mode=mode, stream='\0"\\中文𝄞'.encode())
            self.check(cfg, b'\0\0', stream=b'\xff' if cfg[0] == 3 else b's')

    def test_empty_audio_and_error_precedence(self):
        for cfg in CONFIGS:
            for mode in (0, 1):
                self.assertEqual(self.check(cfg, b'', mode=mode, capacity=0, limit=0), 0)
                self.assertEqual(self.check(cfg, b'', mode=mode, input_rate=0, capacity=0), E+3)
                self.check(cfg, b'x', mode=mode, input_rate=0, limit=0, capacity=0)
            for channels in (0, 2, 65535, 65536, 0xffffffff):
                self.assertEqual(self.check(cfg, b'', channels=channels, input_rate=0, capacity=0), E+2)
            self.assertEqual(self.check(cfg, b'', input_encoding=7, input_rate=0), E+2)
        self.assertEqual(self.check(CONFIGS[4], b'x', limit=0), E+5)
        self.assertEqual(self.check(CONFIGS[4], b'x', limit=1), E+4)
        self.assertEqual(self.check(CONFIGS[0], b'x', mode=1, limit=0), E+4)

    def test_every_output_capacity(self):
        for cfg in CONFIGS:
            for mode in (0, 1):
                expected = reference(cfg[0], b's', cfg[1], cfg[2], MAX, b'\0\1\2\3', mode, cfg[2], cfg[1], 1)
                for capacity in range(len(expected)+2):
                    self.check(cfg, b'\0\1\2\3', mode=mode, stream=b's', capacity=capacity)

    def test_wire_limits_conversion_and_maximum_extents(self):
        for cfg in CONFIGS:
            for mode in (0, 1):
                expected = reference(cfg[0], b's', cfg[1], cfg[2], MAX, b'\0'*10, mode, cfg[2], cfg[1], 1)
                for limit in (0, 1, 4, 5, 9, 10, len(expected)-1, len(expected), len(expected)+1):
                    self.check(cfg, b'\0'*10, mode=mode, stream=b's', limit=limit)
        large = b'\0'*MAX
        self.check(CONFIGS[4], large, capacity=MAX)
        self.check(CONFIGS[0], large, capacity=MAX)
        self.check(CONFIGS[0], large, mode=1, capacity=MAX)
        self.check(CONFIGS[0], large, limit=(1<<64)-1, capacity=MAX)
        self.check(CONFIGS[2], b'\0', stream=b'\0'*MAX)
        self.check(CONFIGS[0], b'\0', stream=b'\0'*MAX, limit=(1<<64)-1, capacity=MAX)

    def test_deterministic_audio_messages(self):
        rng = random.Random(714023)
        for _ in range(1500):
            cfg = rng.choice(CONFIGS)
            self.check(cfg, rng.randbytes(rng.randrange(120)), mode=rng.randrange(2),
                       channels=rng.choice((1, 1, 1, 2)), input_rate=rng.choice((cfg[1], cfg[1], 0)),
                       input_encoding=rng.choice((cfg[2], cfg[2], 9)),
                       limit=rng.choice((0, 70, MAX)), capacity=rng.choice((0, 64, 256, 512)))

    def test_invalid_configuration_and_utf8(self):
        for cfg in ((5, 8000, 0), (0, 0, 0), (1, 16000, 0), (2, 8000, 2), (4, 1, 0)):
            self.assertEqual(self.check(cfg, b'x', mode=1, input_rate=0, limit=0, stream=b'\xff'), E+1)
        for cfg in CONFIGS:
            for stream in (b'', b'\xff', b'\xed\xa0\x80'):
                self.check(cfg, b'\0\0', stream=stream)

    def test_unaligned_and_borrowed_guards(self):
        source, ident, out = Buffer(b'X\0\1Y'), Buffer(b'XstreamY'), Buffer(256, fill=0xCC)
        fn = self.lib.pc_telephony_pcm16_encode
        args = [0, C.c_void_p(ident.ptr.value+1), 6, 8000, 0, MAX,
                C.c_void_p(source.ptr.value+1), 2, 8000, C.c_void_p(out.ptr.value+1), 254]
        expected = reference(0, b'stream', 8000, 0, MAX, b'\0\1', 1, 0, 8000, 1)
        self.assertEqual(fn(*args), len(expected))
        self.assertEqual(out.bytes(), b'\xcc'+expected+b'\xcc'*(255-len(expected)))
        before = out.bytes()
        for index, value, wanted in [(1, None, 2), (2, MAX+1, 1), (6, None, 2),
                                     (6, C.c_void_p((1<<64)-1), 3), (9, None, 2)]:
            changed = args.copy(); changed[index] = value
            self.assertEqual(fn(*changed) >> 32, wanted)
        for pointer, size in ((source.ptr, source.size), (ident.ptr, ident.size)):
            changed = args.copy(); changed[9:11] = pointer, size
            self.assertEqual(fn(*changed) >> 32, 4)
        self.assertEqual(out.bytes(), before)
        for buf in (source, ident, out):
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
                                   bridge=Path(__file__).with_name('telephony_audio_oracle.rs'))
    if args.oracle_library:
        os.environ['PIPECAT_TELEPHONY_AUDIO_ORACLE'] = str(args.oracle_library.resolve())
    result = unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(TelephonyAudioNativeTests))
    if args.report:
        cls = TelephonyAudioNativeTests
        receipt = getattr(getattr(cls, 'lib', None), 'hia_receipt', {})
        args.report.write_text(json.dumps(dict(schema='pipecat.hia.telephony-audio-test.v1',
            status='PASS' if result.wasSuccessful() and not result.skipped else 'FAIL',
            tests_run=result.testsRun, errors=len(result.errors), failures=len(result.failures), skipped=len(result.skipped),
            native_calls=getattr(cls, 'native_calls', 0), original_calls=getattr(cls, 'original_calls', 0),
            original_oracle_used=getattr(cls, 'original', None) is not None,
            source_sha256=receipt.get('source_sha256'), native_transport=False), indent=2)+'\n')
    return 0 if result.wasSuccessful() and not result.skipped else 1


if __name__ == '__main__':
    raise SystemExit(main())
