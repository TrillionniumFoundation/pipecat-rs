"""Original-crate Bedrock settings parity and atomic borrowed ABI controls."""
from __future__ import annotations
import copy
import ctypes as C
import gzip
import hashlib
import json
import math
import os
from pathlib import Path
import random
import struct
import subprocess
import sys
import tomllib
import unittest

from native import Buffer, HIA_ROOT, load_module
import build_bedrock_settings_oracle as original
from bedrock_settings_cases import ERRORS, base, bits, cases, pack, setting, unpack
from value_forest_fixture import Forest, MAX, NONE

HERE = Path(__file__).resolve().parent
BAD_DESCRIPTOR, BAD_FOREST, SMALL = 0x80000b01, 0x80000b02, 0x80000b03
FILL = 0xa5


def corpus_bytes(rows):
    return b''.join((json.dumps(c, ensure_ascii=False, separators=(',', ':'), sort_keys=True) + '\n').encode() for c in rows)


def fixture(rows, document=None):
    f = document if document is not None else json.loads(gzip.decompress((HERE / 'data/bedrock_settings_original.json.gz').read_bytes()))
    r = f['receipt']; data = corpus_bytes(rows)
    if (f['schema'] != 'pipecat.hia.bedrock-settings-fixture.v1'
            or r['schema'] != 'pipecat.hia.bedrock-settings-oracle-build.v1'
            or r['original_complete_crates'] is not True or r['production_sources_modified'] is not False
            or r['sources'] != original.source_snapshot()
            or r['bridge_sha256'] != original.digest(HERE / 'bedrock_settings_oracle.rs')
            or r['builder_sha256'] != original.digest(original.__file__)
            or f['cases_source_sha256'] != original.digest(HERE / 'bedrock_settings_cases.py')
            or r['execution']['input_sha256'] != hashlib.sha256(data).hexdigest()
            or r['execution']['cases'] != len(rows) or r['execution']['adapter_errors'] != 0
            or len(f['results']) != len(rows)
            or hashlib.sha256(f['output_jsonl'].encode()).hexdigest() != r['execution']['output_sha256']
            or [json.loads(line) for line in f['output_jsonl'].splitlines()] != f['results']):
        raise AssertionError('original Bedrock settings identity changed')
    pins = {(v['name'], v['version']): v for v in tomllib.loads((HIA_ROOT.parent / 'rust/Cargo.lock').read_text())['package']}
    for v in r['dependencies']:
        pin = pins.get((v['name'], v['version']))
        if pin is None or any(v.get(k) != pin.get(k) for k in ('source', 'checksum')):
            raise AssertionError('original dependency identity changed')
    return f


class BedrockSettingsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('services/bedrock_settings')
        cls.retained = cls.live = 0

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(bedrock_settings_retained=cls.retained, live_original_calls=cls.live)), flush=True)

    def execute(self, fields, nodes, pool, capacity=83, want=None):
        f, n, p = map(Buffer, [fields, nodes, pool]); out = Buffer(capacity, fill=FILL)
        result = self.lib.pc_bedrock_settings_resolve(f.ptr, f.size, n.ptr, n.size, p.ptr, p.size, out.ptr, out.size)
        if want is not None: self.assertEqual(result, want)
        if result:
            self.assertEqual(out.bytes(), bytes([FILL]) * capacity)
        else:
            self.assertEqual(struct.unpack_from('<I', out.bytes())[0], 1)
            self.assertEqual(out.bytes()[64:], bytes([FILL]) * (capacity - 64))
        for a, expected in zip([f, n, p], [fields, nodes, pool]): self.assertEqual(a.bytes(), expected)
        for a in [f, n, p, out]: a.assert_canaries()
        return result, out.bytes()

    def test_01_original_complete_crate_corpus_and_optional_live_replay(self):
        rows = cases(); retained = fixture(rows); expected = retained['results']
        path = os.environ.get('PIPECAT_BEDROCK_SETTINGS_ORACLE')
        if path:
            root = Path(path); receipt = json.loads((root / 'bedrock-settings-oracle.build.json').read_text())
            executable = root / 'target/release/bedrock-settings-oracle'
            for key in ['sources', 'bridge_sha256', 'builder_sha256', 'original_lock_sha256', 'dependencies']:
                self.assertEqual(receipt[key], retained['receipt'][key])
            self.assertEqual(original.digest(executable), receipt['artifact_sha256'])
            r = subprocess.run([str(executable)], input=corpus_bytes(rows), capture_output=True, timeout=180)
            self.assertEqual(r.returncode, 0); self.assertFalse(r.stderr)
            observed = [json.loads(line) for line in r.stdout.splitlines()]
            self.assertEqual(observed, expected); type(self).live += len(rows)
            self.assertEqual(original.digest(executable), receipt['artifact_sha256'])
        for case, wanted in zip(rows, expected, strict=True):
            fields, nodes, pool = pack(case)
            result, output = self.execute(fields, nodes, pool)
            observed = unpack(output, nodes, pool) if result == 0 else {'ok': False, 'error': ERRORS.get(result, hex(result))}
            self.assertEqual(observed, wanted, case['label'])
            type(self).retained += 1

    def test_02_full_binary64_exponent_controls_and_signed_zero(self):
        rng = random.Random(0x425353414d504c45)
        values = [((sign << 63) | (exp << 52) | mantissa)
                  for sign in [0, 1] for exp in range(2048)
                  for mantissa in [0, 1, (1 << 52) - 1]]
        values += [rng.getrandbits(64) for _ in range(1024)]
        for index, value in enumerate(values):
            name = ['request_temperature_bits', 'settings_temperature_bits', 'settings_top_p_bits'][index % 3]
            case = base(); case[name] = value
            x = struct.unpack('<d', struct.pack('<Q', value))[0]
            valid = math.isfinite(x) and 0.0 <= x <= 1.0
            fields, nodes, pool = pack(case)
            result, output = self.execute(fields, nodes, pool, want=0 if valid else 0x80000b13)
            if valid:
                observed = unpack(output, nodes, pool)
                self.assertEqual(observed['top_p_bits' if name == 'settings_top_p_bits' else 'temperature_bits'], value)
        for value in [0, 1 << 63]:
            case = base(); case['settings_temperature_bits'] = value
            fields, nodes, pool = pack(case)
            _, output = self.execute(fields, nodes, pool, want=0)
            self.assertEqual(struct.unpack_from('<Q', output, 32)[0], value)

    def test_03_all_capacities_and_semantic_error_precedence(self):
        case = base(); case['request'].update(model='claude-5', system_instruction='', max_tokens=1, temperature=-0.0,
            settings={'top_p': setting(1.), 'base': {'extra': {'effort': 'max', 'latency': 'optimized',
                       'stop_sequences': ['x'], 'enable_prompt_caching': True, 'additional_model_request_fields': {'x': [1, 2]}}}})
        data = pack(case)
        for capacity in range(64): self.execute(*data, capacity=capacity, want=SMALL)
        self.execute(*data, capacity=64, want=0); self.execute(*data, capacity=MAX, want=0)
        case['request']['model'] = '..'
        for capacity in [0, 1, 63, 64]: self.execute(*pack(case), capacity=capacity, want=0x80000b11)

    def test_04_descriptor_forest_and_utf8_admission(self):
        fields, nodes, pool = pack(base())
        self.execute(fields[:-1], nodes, pool, want=BAD_DESCRIPTOR)
        self.execute(fields + b'\0', nodes, pool, want=BAD_DESCRIPTOR)
        for off, value in [(0, 0), (4, 3), (24, 2), (36, 3), (48, 2), (52, 3), (60, 1),
                           (72, 2), (76, 3), (96, 3), (100, 1), (120, 64), (124, 1),
                           (8, 0xffffffff), (12, 0xffffffff), (112, 0), (116, 0),
                           (16, 1), (20, 1), (28, 1), (40, 1), (56, 1), (64, 1), (80, 1), (88, 1), (104, 1)]:
            altered = bytearray(fields); struct.pack_into('<I', altered, off, value)
            self.execute(bytes(altered), nodes, pool, want=BAD_DESCRIPTOR)
        self.execute(fields, b'bad', pool, want=BAD_FOREST)
        altered = bytearray(pool); altered[0] = 0xff
        self.execute(fields, nodes, bytes(altered), want=BAD_DESCRIPTOR)
        forest = Forest(); index = forest.add([]); fn, fp = forest.wire()
        altered = bytearray(fields); struct.pack_into('<I', altered, 112, index)
        self.execute(bytes(altered), fn, pool + fp, want=BAD_DESCRIPTOR)

    def test_05_extent_alias_null_and_address_wrap_guards(self):
        fields, nodes, pool = pack(base()); f, n, p = map(Buffer, [fields, nodes, pool]); out = Buffer(128, fill=FILL)
        args = [f.ptr, f.size, n.ptr, n.size, p.ptr, p.size, out.ptr, out.size]
        for position in [0, 2, 4, 6]:
            for pointer, length, code in [(C.c_void_p(1), MAX + 1, 1), (C.c_void_p(0), 1, 2), (C.c_void_p((1 << 64) - 8), 16, 3)]:
                changed = args.copy(); changed[position:position + 2] = [pointer, length]
                self.assertEqual(self.lib.pc_bedrock_settings_resolve(*changed), code << 32)
                self.assertEqual(out.bytes(), bytes([FILL]) * out.size)
        for b in [f, p]:
            changed = args.copy(); changed[6:8] = [b.ptr, b.size]
            self.assertEqual(self.lib.pc_bedrock_settings_resolve(*changed), 4 << 32)
        # Empty immutable ranges may alias any pointer and are not dereferenced.
        changed = args.copy(); changed[2:4] = [f.ptr, 0]
        self.assertEqual(self.lib.pc_bedrock_settings_resolve(*changed), 0)
        for b in [f, n, p, out]: b.assert_canaries()

    def test_06_unaligned_fields_rows_and_outputs(self):
        case = base(); case['request']['extra'] = {'additional_model_request_fields': {'中': [1, True, None]}, 'latency': 'standard'}
        fields, nodes, pool = pack(case); _, expected = self.execute(fields, nodes, pool, capacity=64)
        for offset in range(1, 8):
            a = [Buffer(bytes([FILL]) * offset + raw) for raw in [fields, nodes, pool]]
            out = Buffer(offset + 83, fill=FILL)
            args = []
            for b, raw in zip(a, [fields, nodes, pool]): args += [C.c_void_p(b.ptr.value + offset), len(raw)]
            args += [C.c_void_p(out.ptr.value + offset), 83]
            self.assertEqual(self.lib.pc_bedrock_settings_resolve(*args), 0)
            self.assertEqual(out.bytes(), bytes([FILL]) * offset + expected + bytes([FILL]) * 19)
            for b in a + [out]: b.assert_canaries()

    def test_07_large_borrowed_system_and_exact_stop_limits(self):
        case = base(); model = case['request']['model']; case['request']['system_instruction'] = 's' * (MAX - len(model))
        fields, nodes, pool = pack(case); self.assertEqual(len(pool), MAX)
        _, output = self.execute(fields, nodes, pool, want=0)
        self.assertEqual(unpack(output, nodes, pool)['system_instruction'], case['request']['system_instruction'])
        for count in [0, 1, 8192, 8193]:
            case = base(); case['request']['extra'] = {'stop_sequences': ['x'] * count}
            self.execute(*pack(case), want=0 if count <= 8192 else 0x80000b16)
        for text in ['x' * 1024, 'x' * 1025, '中' * 341, '中' * 342]:
            case = base(); case['request']['extra'] = {'stop_sequences': [text]}
            self.execute(*pack(case), want=0 if len(text.encode()) <= 1024 else 0x80000b16)

    def test_08_direct_native_receipt_and_deterministic_generation(self):
        receipt = self.lib.hia_receipt; claims = receipt['artifacts']['shared']['claims']
        self.assertTrue(claims['direct_machine_code'])
        for k in ['fallback_used', 'c_codegen_used', 'rust_codegen_used', 'llvm_codegen_used', 'assembler_used']:
            self.assertFalse(claims[k])
        subprocess.run([sys.executable, '-B', str(HIA_ROOT / 'services/generate_bedrock_settings.py'), '--check'],
                       check=True, capture_output=True, text=True)
        source = (HIA_ROOT / 'services/bedrock_settings.hia').read_text()
        self.assertNotIn('buffer.try_new', source); self.assertNotIn('effects(alloc', source)

    def test_09_retained_oracle_output_is_bound_to_execution(self):
        rows = cases(); document = fixture(rows)
        altered = copy.deepcopy(document); altered['results'][0]['model'] = 'changed'
        with self.assertRaisesRegex(AssertionError, 'identity changed'): fixture(rows, altered)
        altered = copy.deepcopy(document); altered['output_jsonl'] = altered['output_jsonl'].replace('nova-lite', 'nova-FAKE', 1)
        with self.assertRaisesRegex(AssertionError, 'identity changed'): fixture(rows, altered)
        altered = copy.deepcopy(document); altered['receipt']['execution']['output_sha256'] = '0' * 64
        with self.assertRaisesRegex(AssertionError, 'identity changed'): fixture(rows, altered)


if __name__ == '__main__': unittest.main()
