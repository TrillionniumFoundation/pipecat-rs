"""Borrowed Pipecat Frame decoding in real, composed HIA machine code."""
import ctypes
import hashlib
import json
import math
import os
from pathlib import Path
import random
import shutil
import struct
import subprocess
import sys
import tomllib
import unittest
from native import Buffer, load_module
from test_protobuf_native import key, varint

INVALID, SMALL, DEPTH, NUMBER, LIMIT, MISSING = (0x80000000 + n for n in range(1, 7))

# The oracle compiles the repository's original protobuf.rs byte for byte.
# Only crate-level error/size plumbing and an FFI result bridge are supplied.
ORACLE_BRIDGE = r'''mod original;
use prost::Message;
const DEFAULT_MAX_MESSAGE_BYTES: usize = 1024 * 1024;
#[derive(Debug)]
enum ProtocolError {
    MissingField(&'static str), InvalidField(&'static str),
    Json(serde_json::Error), Protobuf(prost::DecodeError), Size,
}
impl From<serde_json::Error> for ProtocolError { fn from(e: serde_json::Error) -> Self { Self::Json(e) } }
impl From<prost::DecodeError> for ProtocolError { fn from(e: prost::DecodeError) -> Self { Self::Protobuf(e) } }
fn check_size(size: usize, limit: usize) -> Result<(), ProtocolError> {
    if size > limit { Err(ProtocolError::Size) } else { Ok(()) }
}
fn error_code(error: ProtocolError) -> u64 {
    0x80000000 | match error {
        ProtocolError::Size => 5,
        ProtocolError::MissingField(_) => 6,
        ProtocolError::Json(e) if e.to_string().starts_with("number out of range") => 4,
        ProtocolError::Json(e) if e.to_string().starts_with("recursion limit exceeded") => 3,
        _ => 1,
    }
}
#[no_mangle]
pub unsafe extern "C" fn pc_prost_frame_decode(p: *const u8, n: usize, limit: usize, out: *mut u8, capacity: usize) -> u64 {
    let input = if n == 0 { &[] } else { std::slice::from_raw_parts(p, n) };
    let frame = match original::Frame::parse_with_limit(input, limit) {
        Ok(frame) => frame,
        Err(error) => return error_code(error),
    };
    let bytes = frame.encode_to_vec();
    if bytes.len() > capacity { return 0x80000002; }
    if !bytes.is_empty() { std::ptr::copy_nonoverlapping(bytes.as_ptr(), out, bytes.len()); }
    bytes.len() as u64
}
'''

def build_original_oracle(destination, cargo='cargo', rustc=None):
    """Build a separate original-Rust oracle; never participates in HIA execution."""
    destination = Path(destination).resolve()
    destination.mkdir(parents=True, exist_ok=False)
    (destination / 'src').mkdir()
    repository = Path(__file__).resolve().parents[2]
    original = repository / 'rust/crates/pipecat-protocol/src/protobuf.rs'
    original_lock = repository / 'rust/Cargo.lock'
    original_bytes = original.read_bytes()
    original_lock_bytes = original_lock.read_bytes()
    (destination / 'src/original.rs').write_bytes(original_bytes)
    (destination / 'src/lib.rs').write_text(ORACLE_BRIDGE)
    (destination / 'Cargo.toml').write_text('''[package]
name = "pipecat-protobuf-original-oracle"
version = "0.0.0"
edition = "2021"
[lib]
crate-type = ["cdylib"]
[dependencies]
prost = "=0.13.5"
serde_json = "=1.0.151"
''')
    (destination / 'Cargo.lock').write_bytes(original_lock_bytes)
    environment = dict(os.environ)
    if rustc:
        environment['RUSTC'] = shutil.which(rustc) or str(Path(rustc).resolve())
    environment['CARGO_TARGET_DIR'] = str(destination / 'target')
    command = [str(cargo), 'build', '--release']
    result = subprocess.run(command, cwd=destination, env=environment,
                            text=True, capture_output=True, timeout=600)
    (destination / 'build.stdout.log').write_text(result.stdout)
    (destination / 'build.stderr.log').write_text(result.stderr)
    if result.returncode:
        raise RuntimeError('Original Rust oracle build failed; see ' + str(destination / 'build.stderr.log'))
    actual_lock = tomllib.loads((destination / 'Cargo.lock').read_text())
    pinned = {(p['name'], p['version']): (p.get('source'), p.get('checksum'))
              for p in tomllib.loads(original_lock_bytes.decode())['package']}
    dependencies = []
    for package in actual_lock['package']:
        if package['name'] == 'pipecat-protobuf-original-oracle':
            continue
        identity = (package['name'], package['version'])
        if pinned.get(identity) != (package.get('source'), package.get('checksum')):
            raise RuntimeError('Oracle dependency differs from original Cargo.lock: ' + repr(identity))
        dependencies.append(package)
    if original.read_bytes() != original_bytes:
        raise RuntimeError('Original source changed during oracle build')
    if original_lock.read_bytes() != original_lock_bytes:
        raise RuntimeError('Original dependency lock changed during oracle build')
    library = destination / 'target/release/libpipecat_protobuf_original_oracle.so'
    manifest = dict(schema='pipecat.hia.protobuf-original-oracle.v1',
                    source_sha256=hashlib.sha256(original_bytes).hexdigest(),
                    original_lock_sha256=hashlib.sha256(original_lock_bytes).hexdigest(),
                    bridge_sha256=hashlib.sha256(ORACLE_BRIDGE.encode()).hexdigest(),
                    dependencies=dependencies, command=command,
                    library=str(library.relative_to(destination)),
                    library_sha256=hashlib.sha256(library.read_bytes()).hexdigest())
    for name, executable in [('rustc', environment.get('RUSTC', 'rustc')), ('cargo', str(cargo))]:
        manifest[name] = subprocess.check_output([executable, '--version'], text=True).strip()
    (destination / 'oracle-build.json').write_text(json.dumps(manifest, indent=2) + '\n')
    return library

def uint(tag, value):
    return key(tag, 0) + varint(value)

def blob(tag, data):
    return key(tag, 2) + varint(len(data)) + data

def envelope(kind, body):
    return blob(kind, body)

def empty(kind):
    return dict(kind=kind, id=0, name=b'', text=b'', audio=b'', sample_rate=0,
                num_channels=0, pts=None, user_id=b'', timestamp=b'', data=b'')

def canonical(value):
    """Canonical protobuf bytes from decoded scalars, independent of HIA encoding."""
    kind = value['kind']
    body = b''
    if kind == 4:
        body = blob(1, value['data']) if value['data'] else b''
    else:
        if value['id']:
            body += uint(1, value['id'])
        if value['name']:
            body += blob(2, value['name'])
        if kind in (1, 3) and value['text']:
            body += blob(3, value['text'])
        if kind == 2:
            if value['audio']:
                body += blob(3, value['audio'])
            body += uint(4, value['sample_rate']) + uint(5, value['num_channels'])
            if value['pts'] is not None:
                body += uint(6, value['pts'])
        if kind == 3:
            if value['user_id']:
                body += blob(4, value['user_id'])
            if value['timestamp']:
                body += blob(5, value['timestamp'])
    return envelope(kind, body)

class WireError(ValueError):
    pass

def read_varint(raw, at, end):
    result = 0
    for shift in range(0, 70, 7):
        if at >= end:
            raise WireError('truncated varint')
        byte = raw[at]; at += 1
        if shift == 63 and byte > 1:
            raise WireError('varint exceeds uint64')
        result |= (byte & 127) << shift
        if not byte & 128:
            return result, at
    raise WireError('unterminated varint')

def field(raw, at, end, depth):
    tag_wire, at = read_varint(raw, at, end)
    tag, wire = divmod(tag_wire, 8)
    if not 1 <= tag <= (1 << 29) - 1 or wire > 5:
        raise WireError('invalid field key')
    if wire != 4 and depth >= 100:
        raise WireError('prost recursion budget')
    if wire == 0:
        value, at = read_varint(raw, at, end)
    elif wire in (1, 5):
        width = 8 if wire == 1 else 4
        if at + width > end:
            raise WireError('truncated fixed width')
        value, at = raw[at:at + width], at + width
    elif wire == 2:
        size, at = read_varint(raw, at, end)
        if size > end - at:
            raise WireError('truncated blob')
        value, at = raw[at:at + size], at + size
    elif wire == 3:
        value = None
        while True:
            child_tag, child_wire, _, at = field(raw, at, end, depth + 1)
            if child_wire == 4:
                if child_tag != tag:
                    raise WireError('mismatched group')
                break
    else:
        value = None
    return tag, wire, value, at

def reference(raw):
    """Independent byte reader and mutable-message merge model of Prost 0.13.5."""
    current, at = None, 0
    while at < len(raw):
        kind, wire, body, at = field(raw, at, len(raw), 0)
        if wire == 4:
            raise WireError('unexpected end group')
        if kind > 5:
            continue
        if wire != 2:
            raise WireError('oneof message wire type')
        if current is None or current['kind'] != kind:
            current = empty(kind)
        fields = {1: ('id', 0), 2: ('name', 2)}
        if kind == 1:
            fields[3] = ('text', 2)
        elif kind == 2:
            fields.update({3: ('audio', 2), 4: ('sample_rate', 0),
                           5: ('num_channels', 0), 6: ('pts', 0)})
        elif kind == 3:
            fields.update({3: ('text', 2), 4: ('user_id', 2), 5: ('timestamp', 2)})
        elif kind == 4:
            fields = {1: ('data', 2)}
        offset = 0
        while offset < len(body):
            tag, field_wire, value, offset = field(body, offset, len(body), 1)
            if field_wire == 4:
                raise WireError('unexpected inner end group')
            if tag not in fields:
                continue
            name, expected_wire = fields[tag]
            if field_wire != expected_wire:
                raise WireError('known field wire type')
            if expected_wire == 2 and name != 'audio':
                value.decode('utf-8')
            if name in ('sample_rate', 'num_channels'):
                value &= (1 << 32) - 1
            current[name] = value
    if current is None:
        return MISSING
    if current['kind'] == 2:
        if (not current['sample_rate'] or not current['num_channels'] or
                len(current['audio']) % (2 * current['num_channels'])):
            return INVALID
    if current['kind'] == 4:
        def finite(text):
            value = float(text)
            if not math.isfinite(value):
                raise OverflowError(text)
            return value
        def integer(text):
            value = int(text)
            return value if -(1 << 63) <= value < (1 << 64) else finite(text)
        def forbidden(text):
            raise ValueError(text)
        try:
            parsed = json.loads(current['data'].decode(), parse_int=integer,
                                parse_float=finite, parse_constant=forbidden)
            def check(value, depth=0):
                if isinstance(value, str):
                    value.encode('utf-8')
                elif isinstance(value, (list, dict)):
                    if depth >= 127:
                        raise RecursionError('serde depth')
                    if isinstance(value, dict):
                        for name in value:
                            check(name, depth + 1)
                        value = value.values()
                    for item in value:
                        check(item, depth + 1)
            check(parsed)
        except OverflowError:
            return NUMBER
        except RecursionError:
            return DEPTH
        except (ValueError, UnicodeError):
            return INVALID
    return current

class FrameDecodeNativeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/frame_decode')
        cls.original = None
        cls.original_calls = 0
        if os.environ.get('PIPECAT_PROTOBUF_ORACLE'):
            cls.original = ctypes.CDLL(os.environ['PIPECAT_PROTOBUF_ORACLE'])
            cls.original.pc_prost_frame_decode.argtypes = [ctypes.c_void_p, ctypes.c_size_t,
                                                           ctypes.c_size_t, ctypes.c_void_p,
                                                           ctypes.c_size_t]
            cls.original.pc_prost_frame_decode.restype = ctypes.c_uint64

    def compare_original(self, source, value, limit, capacity):
        if self.original is None:
            return
        out = Buffer(max(2, source.size + 32), fill=0xCC)
        result = self.original.pc_prost_frame_decode(source.ptr, source.size,
                                                     (1 << 20) if limit is None else limit,
                                                     out.ptr, out.size)
        type(self).original_calls += 1
        out.assert_canaries(); source.assert_canaries()
        if isinstance(value, int):
            if value == SMALL:
                self.assertLess(result, 0x80000000)
                self.assertLess(capacity, 160)
            else:
                self.assertGreaterEqual(result, 0x80000000, source.bytes()[:160])
                self.assertEqual(out.bytes(), b'\xcc' * out.size)
        else:
            self.assertLess(result, 0x80000000, (value, source.bytes()[:160]))
            self.assertEqual(out.bytes()[:result], canonical(value))
            self.assertEqual(out.bytes()[result:], b'\xcc' * (out.size - result))

    def decode(self, raw, capacity=192, limit=None):
        source, out = Buffer(raw), Buffer(capacity, fill=0xCC)
        if limit is None:
            result = self.lib.pc_frame_decode(source.ptr, source.size, out.ptr, out.size)
        else:
            result = self.lib.pc_frame_decode_with_limit(source.ptr, source.size, limit, out.ptr, out.size)
        source.assert_canaries(); out.assert_canaries()
        self.assertEqual(source.bytes(), raw)
        if result >= 0x80000000:
            self.assertEqual(out.bytes(), b'\xcc' * capacity)
            self.compare_original(source, result, limit, capacity)
            return result
        self.assertEqual(out.bytes()[160:], b'\xcc' * (capacity - 160))
        words = struct.unpack('<20Q', out.bytes()[:160])
        self.assertEqual(words[0], 1)
        self.assertEqual(words[1], result)
        self.assertEqual(words[19], len(raw))
        value = empty(result)
        value['id'], value['sample_rate'], value['num_channels'] = words[2], words[9], words[10]
        self.assertIn(words[11], (0, 1))
        if not words[11]:
            self.assertEqual(words[12], 0)
        value['pts'] = words[12] if words[11] else None
        for name, index in [('name', 3), ('text', 5), ('audio', 7), ('user_id', 13),
                            ('timestamp', 15), ('data', 17)]:
            start, size = words[index:index + 2]
            self.assertLessEqual(start, len(raw))
            self.assertLessEqual(size, len(raw) - start)
            value[name] = raw[start:start + size]
        self.compare_original(source, value, limit, capacity)
        return value

    def check(self, raw):
        try:
            expected = reference(raw)
        except (WireError, UnicodeError):
            expected = INVALID
        self.assertEqual(self.decode(raw), expected, raw[:160])
        return expected

    def test_all_original_wire_families_and_defaults(self):
        golden = bytes([10, 9, 8, 1, 18, 1, 120, 26, 2, 104, 105])
        value = self.check(golden)
        self.assertEqual((value['kind'], value['id'], value['name'], value['text']), (1, 1, b'x', b'hi'))
        self.assertEqual(self.check(b'\x2a\x02\x08\x07')['id'], 7)
        for kind in (1, 3, 5):
            self.assertEqual(self.check(envelope(kind, b'')), empty(kind))
        self.assertEqual(self.check(envelope(2, b'')), INVALID)
        self.assertEqual(self.check(envelope(4, b'')), INVALID)
        text = '你好🙂'.encode()
        self.check(envelope(3, uint(1, (1 << 64) - 1) + blob(2, b'n') + blob(3, text) +
                            blob(4, b'user') + blob(5, b'time')))
        for data in (b'null', b'true', b'false', b'0', b'-1.25', b'"hello"', b'[]', b'{}',
                     '{"text":"你好","dup":1,"dup":2}'.encode()):
            self.assertEqual(self.check(envelope(4, blob(1, data)))['data'], data)

    def test_audio_uint32_cast_pts_and_pcm_validation(self):
        for pts in (None, 0, (1 << 64) - 1):
            for channels in (1, 2, 7):
                body = blob(3, bytes(range(4 * channels))) + uint(4, 16000) + uint(5, channels)
                if pts is not None:
                    body += uint(6, pts)
                self.assertEqual(self.check(envelope(2, body))['pts'], pts)
        # Prost uint32 merge casts the decoded uint64, including overrange values.
        body = uint(4, (1 << 32) + 8000) + uint(5, (1 << 32) + 2) + blob(3, b'abcd')
        value = self.check(envelope(2, body))
        self.assertEqual((value['sample_rate'], value['num_channels']), (8000, 2))
        for body in (uint(4, 8000), uint(5, 1), uint(4, 8000) + uint(5, 1) + blob(3, b'x'),
                     uint(4, 8000) + uint(5, 2) + blob(3, b'xx'), uint(4, 1 << 32) + uint(5, 1)):
            self.assertEqual(self.check(envelope(2, body)), INVALID)

    def test_same_kind_merge_other_kind_replace_and_empty_overwrite(self):
        raw = envelope(1, uint(1, 9) + blob(2, b'name') + blob(3, b'old'))
        merged = raw + blob(25, b'ignored') + envelope(1, blob(3, b'new'))
        value = self.check(merged)
        self.assertEqual((value['id'], value['name'], value['text']), (9, b'name', b'new'))
        value = self.check(raw + envelope(1, uint(1, 0) + blob(2, b'') + blob(3, b'')))
        self.assertEqual((value['id'], value['name'], value['text']), (0, b'', b''))
        self.assertEqual(self.check(raw + envelope(5, uint(1, 5)) + envelope(1, b'')), empty(1))
        audio = envelope(2, blob(3, b'ab') + uint(4, 8000) + uint(5, 1) + uint(6, 99))
        value = self.check(audio + envelope(2, blob(3, b'')))
        self.assertEqual((value['audio'], value['pts']), (b'', 99))
        self.assertEqual(self.check(audio + envelope(2, uint(6, 0)))['pts'], 0)

    def test_final_kind_semantics_but_every_encountered_string_checked(self):
        text = envelope(1, blob(3, b'ok'))
        self.check(envelope(2, b'') + text)
        self.check(envelope(4, blob(1, b'not JSON')) + text)
        self.check(envelope(4, blob(1, b'not JSON')) + envelope(4, blob(1, b'null')))
        self.assertEqual(self.check(envelope(4, blob(1, b'\xff')) + text), INVALID)
        self.assertEqual(self.check(envelope(1, blob(3, b'\xff') + blob(3, b'ok'))), INVALID)
        self.assertEqual(self.check(envelope(3, blob(5, b'\xed\xa0\x80')) + text), INVALID)

    def test_unknown_fields_groups_wrong_wire_and_truncation(self):
        unknown = uint(99, (1 << 64) - 1) + key(98, 1) + b'12345678' + key(97, 5) + b'abcd'
        unknown += blob(96, b'\xff\0\xff') + key(95, 3) + uint(1, 12) + key(95, 4)
        self.check(unknown + envelope(1, unknown + blob(3, b'ok')) + unknown)
        for raw in (b'', blob(99, b'ignored')):
            self.assertEqual(self.check(raw), MISSING)
        for raw in (b'\0', b'\xff', b'\x0a\xff', b'\x0a\x07abc', b'\x0c', key(10, 3),
                    key(10, 3) + key(11, 4), uint(1, 2), envelope(1, uint(2, 0)),
                    envelope(1, blob(1, b'')), envelope(2, key(4, 5) + b'1234'),
                    envelope(4, uint(1, 0)), envelope(5, b'\0')):
            self.assertEqual(self.check(raw), INVALID, raw)
            self.assertEqual(self.check(envelope(5, b'') + raw), INVALID, raw)
        self.check(envelope(1, b'\x08' + b'\x80' * 9 + b'\0'))
        self.assertEqual(self.check(envelope(1, b'\x08' + b'\xff' * 9 + b'\x02')), INVALID)

    def test_prost_recursion_budget_and_matching_group_boundaries(self):
        def groups(depth, content=b''):
            return key(90, 3) * depth + content + key(90, 4) * depth
        good = envelope(5, b'')
        self.check(groups(100) + good)
        self.check(groups(99, uint(7, 1)) + good)
        self.assertEqual(self.check(groups(101) + good), INVALID)
        self.assertEqual(self.check(groups(100, uint(7, 1)) + good), INVALID)
        self.check(envelope(5, groups(99)))
        self.check(envelope(5, groups(98, uint(7, 1))))
        self.assertEqual(self.check(envelope(5, groups(100))), INVALID)
        self.assertEqual(self.check(envelope(5, groups(99, uint(7, 1)))), INVALID)

    def test_json_value_range_surrogates_and_depth(self):
        for data in (b'1e309', b'-1e9999', b'9' * 400):
            self.assertEqual(self.decode(envelope(4, blob(1, data))), NUMBER)
        for data in (b'', b'{', b'NaN', b'01', b'true false', b'"\\ud800"', b'"\\udfff"',
                     b'"\\ud800\\u0061"', b'"\xff"'):
            self.assertEqual(self.decode(envelope(4, blob(1, data))), INVALID)
        self.check(envelope(4, blob(1, b'"\\ud83d\\ude00"')))
        # Invalid UTF-8 in opaque unknown fields lies outside the JSON span.
        self.check(blob(90, b'\xff') + envelope(4, blob(1, b' {"x":null} ')) + blob(91, b'\xfe'))
        self.check(envelope(4, blob(1, b'[' * 127 + b'0' + b']' * 127)))
        self.assertEqual(self.decode(envelope(4, blob(1, b'[' * 128 + b'0' + b']' * 128))), DEPTH)

    def test_capacity_limit_and_borrowed_span_contract(self):
        raw = envelope(1, blob(2, b'name') + blob(3, '你好'.encode()))
        expected = self.decode(raw)
        self.assertEqual(self.decode(raw, 160), expected)
        for cap in (0, 1, 159):
            self.assertEqual(self.decode(raw, cap), SMALL)
        self.assertEqual(self.decode(raw, limit=len(raw)), expected)
        self.assertEqual(self.decode(raw, limit=len(raw) - 1), LIMIT)
        self.assertEqual(self.decode(b'\xff', limit=0), LIMIT)
        self.assertEqual(self.decode(b'\xff', 0), INVALID)
        self.assertEqual(self.decode(b'', limit=0), MISSING)
        source = Buffer(raw)
        self.assertEqual(self.lib.pc_frame_decode(source.ptr, source.size, source.ptr, source.size), 4 << 32)
        self.assertEqual(self.lib.pc_frame_decode(None, 1, None, 0), 2 << 32)
        self.assertEqual(self.lib.pc_frame_decode(None, (1 << 20) + 1, None, 0), 1 << 32)
        self.assertEqual(source.bytes(), raw)
        source.assert_canaries()

    def test_exact_maximum_input_extent(self):
        raw = envelope(1, blob(3, b'x' * ((1 << 20) - 8)))
        self.assertEqual(len(raw), 1 << 20)
        decoded = self.decode(raw, 160)
        self.assertEqual(decoded['text'], b'x' * ((1 << 20) - 8))
        self.assertEqual(self.decode(raw, limit=(1 << 20) - 1), LIMIT)

    def test_constructed_random_merge_streams_and_mutations(self):
        rng = random.Random(912884)
        strings = [b'', b'a', b'\0', '你好🙂'.encode(), b'\n\r\t', b'valid']
        json_values = [b'null', b'false', b'[1,2,3]', b'{"a":true}', b'"hello"', b'bad json']
        for _ in range(1500):
            raw = bytearray()
            for _ in range(rng.randrange(1, 9)):
                kind = rng.randrange(1, 6)
                body = bytearray()
                for _ in range(rng.randrange(0, 12)):
                    tag = rng.randrange(1, 9)
                    if (tag == 1 and kind != 4) or (kind == 2 and 4 <= tag <= 6):
                        value = rng.choice([0, 1, 2, 8000, 16000, rng.getrandbits(64)])
                        body += uint(tag, value)
                    elif kind == 4 and tag == 1:
                        body += blob(tag, rng.choice(json_values))
                    elif kind == 2 and tag == 3:
                        body += blob(tag, rng.randbytes(rng.randrange(0, 16)))
                    else:
                        body += blob(tag, rng.choice(strings))
                raw += envelope(kind, body)
                if rng.randrange(3) == 0:
                    raw += uint(rng.randrange(10, 1000), rng.getrandbits(64))
            self.check(bytes(raw))
            if raw:
                at = rng.randrange(len(raw))
                raw[at] ^= 1 << rng.randrange(8)
                self.check(bytes(raw))

    def test_composed_module_provenance(self):
        inputs = {record['module'] for record in self.lib.hia_receipt['inputs']}
        self.assertEqual(inputs, {'protocol/protobuf', 'protocol/utf8', 'protocol/json',
                                  'protocol/json_value', 'protocol/frame_decode'})
        claims = self.lib.hia_receipt['artifacts']['shared']['claims']
        self.assertTrue(claims['direct_machine_code'])
        for key_name in ('fallback_used', 'c_codegen_used', 'rust_codegen_used',
                         'llvm_codegen_used', 'assembler_used'):
            self.assertFalse(claims[key_name])


if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--build-original-oracle', type=Path,
                        help='New output directory for the separately compiled original Rust parser')
    parser.add_argument('--oracle-library', type=Path,
                        help='Existing original Rust oracle; also selectable with PIPECAT_PROTOBUF_ORACLE')
    parser.add_argument('--cargo', default='cargo')
    parser.add_argument('--rustc')
    parser.add_argument('--report', type=Path)
    arguments = parser.parse_args()
    if arguments.build_original_oracle and arguments.oracle_library:
        parser.error('Select either a fresh oracle build or an existing oracle library')
    if arguments.build_original_oracle:
        arguments.oracle_library = build_original_oracle(arguments.build_original_oracle,
                                                           arguments.cargo, arguments.rustc)
    if arguments.oracle_library:
        os.environ['PIPECAT_PROTOBUF_ORACLE'] = str(arguments.oracle_library.resolve())
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(FrameDecodeNativeTests)
    result = unittest.TextTestRunner(verbosity=2).run(suite)
    if arguments.report:
        report = dict(schema='pipecat.hia.frame-decode-test.v1', passed=result.wasSuccessful(),
                      tests=result.testsRun, errors=len(result.errors), failures=len(result.failures),
                      original_oracle_calls=FrameDecodeNativeTests.original_calls,
                      original_oracle_used=FrameDecodeNativeTests.original is not None)
        if hasattr(FrameDecodeNativeTests, 'lib'):
            report['native_build'] = FrameDecodeNativeTests.lib.hia_receipt
        oracle_path = os.environ.get('PIPECAT_PROTOBUF_ORACLE')
        if oracle_path:
            report['original_oracle_sha256'] = hashlib.sha256(Path(oracle_path).read_bytes()).hexdigest()
        arguments.report.write_text(json.dumps(report, indent=2) + '\n')
    sys.exit(0 if result.wasSuccessful() else 1)
