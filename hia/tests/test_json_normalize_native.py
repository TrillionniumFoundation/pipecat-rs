"""Raw JSON to original serde bytes through a fully native ownership pipeline."""
from __future__ import annotations

import ast
import base64
import ctypes as C
import hashlib
import json
import os
from pathlib import Path
import random
import shutil
import subprocess
import sys
import tempfile
import unittest

from native import Buffer, HIA_ROOT, load_module
from json_forest_cases import cases, input_digest
from test_json_forest_native import fixture as forest_fixture
import build_json_forest_oracle as original

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
FILL = 0xa5
SMALL, VALUE_ALLOC, OUTPUT_LIMIT = 0x80000a03, 0x80000a04, 0x80000a05
FOREST_ALLOC, FOREST_LIMIT = 0x80000b02, 0x80000b03
ADMISSION = {0x80000001, 0x80000003, 0x80000004}


class JsonNormalizeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('protocol/json_normalize')
        path = os.environ.get('PIPECAT_JSON_FOREST_ORACLE')
        cls.oracle = original.load(path) if path else None
        cls.calls = cls.retained = cls.normalized = cls.live = 0
        cls.allocation = None

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(json_normalize_retained=cls.retained,
                              normalized_original_values=cls.normalized,
                              native_calls=cls.calls,
                              live_original_calls=cls.live,
                              allocation=cls.allocation)), flush=True)

    def execute(self, raw, *, capacity=None, expected=None):
        source = Buffer(raw)
        size = self.lib.pc_json_normalize_size(source.ptr, source.size)
        type(self).calls += 1
        if capacity is None:
            capacity = min(MAX, size + 19) if size <= MAX else 31
        output = Buffer(capacity, fill=FILL)
        status = self.lib.pc_json_normalize_write(source.ptr, source.size,
                                                  output.ptr, output.size)
        type(self).calls += 1
        want = size if size > MAX or capacity >= size else SMALL
        self.assertEqual(status, want, (raw[:100], size, capacity, status))
        if expected is not None:
            self.assertEqual(status, expected, raw[:200])
        data = output.bytes()[:status] if status <= MAX else b''
        self.assertEqual(output.bytes()[len(data):], bytes([FILL]) *
                         (capacity - len(data)))
        self.assertEqual(source.bytes(), raw)
        source.assert_canaries()
        output.assert_canaries()
        return status, data

    def test_01_all_retained_original_bytes_and_optional_live_original(self):
        fixture = forest_fixture()
        rows = cases()
        self.assertEqual(input_digest(rows), fixture['cases_sha256'])
        self.assertEqual(len(rows), len(fixture['observations']))
        for (label, raw, exact), want in zip(rows, fixture['observations'], strict=True):
            self.assertEqual((label, hashlib.sha256(raw).hexdigest(), exact),
                             (want['label'], want['source_sha256'],
                              want['exact_error_class']))
            status, data = self.execute(raw)
            type(self).retained += 1
            if want['status'] == 0:
                expected = base64.b64decode(want['normalized'], validate=True)
                self.assertEqual(status, len(expected) if len(expected) <= MAX
                                 else OUTPUT_LIMIT, label)
                self.assertEqual(data, expected if len(expected) <= MAX else b'', label)
                type(self).normalized += 1
                if self.oracle:
                    source, output = Buffer(raw), Buffer(len(expected) + 19, fill=FILL)
                    size = self.oracle.oracle_json_normalize(source.ptr, source.size,
                                                            None, 0)
                    result = self.oracle.oracle_json_normalize(source.ptr, source.size,
                                                               output.ptr, output.size)
                    type(self).live += 2
                    self.assertEqual((size, result), (len(expected), len(expected)), label)
                    self.assertEqual(output.bytes(), expected + bytes([FILL]) * 19, label)
                    self.assertEqual(source.bytes(), raw)
                    source.assert_canaries()
                    output.assert_canaries()
            elif not exact and want['status'] in ADMISSION:
                self.assertIn(status, ADMISSION, label)
            else:
                self.assertEqual(status, want['status'], label)

    def test_02_independent_values_duplicate_keys_and_order(self):
        directed = [
            (b' \t\r\nnull \r\n', b'null'),
            (b'-0', b'-0.0'),
            (b'1e0', b'1.0'),
            (b'{"z":{"old":[1,2]},"a":false,"\\u007a":[null,true]}',
             b'{"a":false,"z":[null,true]}'),
            (b'{"a":[1,2],"\\u0061":null}', b'{"a":null}'),
            (b'{"":0,"\\u0000":1,"":2}', b'{"":2,"\\u0000":1}'),
            (b'"\\u00e9\\ud83d\\ude00\\/\\u000a\\u0000"',
             '"é😀/\\n\\u0000"'.encode()),
        ]
        for raw, expected in directed:
            self.assertEqual(self.execute(raw), (len(expected), expected))
        rng = random.Random(0x4a4e4f524d)
        for i in range(256):
            keys = [''.join(rng.choice(['a', 'é', '😀', '\x00', '"', '\\',
                                       '\ue000', '\U00010000'])
                            for _ in range(rng.randrange(1, 8))) for _ in range(6)]
            value = {key: [rng.randrange(-(1 << 63), 1 << 64), key, None,
                           {'z': False, 'a': True}] for key in keys}
            raw = json.dumps(value, ensure_ascii=bool(i % 2), indent=1).encode()
            expected = json.dumps(value, ensure_ascii=False, sort_keys=True,
                                  separators=(',', ':')).encode()
            self.assertEqual(self.execute(raw), (len(expected), expected))

    def test_03_every_short_capacity_preserves_entire_output(self):
        for raw in [b'null', b'-0', b'18446744073709551615', b'"\\u0000"',
                    b'{"z":[true,null],"a":"\\u00e9"}']:
            length, data = self.execute(raw)
            for capacity in range(length):
                self.execute(raw, capacity=capacity, expected=SMALL)
            self.assertEqual(self.execute(raw, capacity=length), (length, data))

    def test_04_admission_profile_and_output_size_boundaries(self):
        for raw, expected in [
            (b'', 0x80000001), (b'{"bad":}', 0x80000001),
            (b'"\xff"', 0x80000001), (b'"\\ud800"', 0x80000001),
            (b'1e9999', 0x80000004),
            (b'[' * 128 + b'0' + b']' * 128, 0x80000003),
            (b'[' + b','.join([b'null'] * (MAX // 48)) + b']', FOREST_LIMIT),
        ]:
            self.execute(raw, capacity=0, expected=expected)
        self.assertEqual(self.execute(b' ' * (MAX - 4) + b'null'), (4, b'null'))
        # Parsing -0 retains a float variant, so serialization expands it by
        # two bytes. These documents straddle the independent output profile.
        raw = b'["' + b'x' * (MAX - 9) + b'",-0]'
        expected = b'["' + b'x' * (MAX - 9) + b'",-0.0]'
        self.assertEqual(len(expected), MAX)
        self.assertEqual(self.execute(raw, capacity=MAX), (MAX, expected))
        raw = b'["' + b'x' * (MAX - 7) + b'",-0]'
        self.assertEqual(len(raw), MAX)
        self.execute(raw, capacity=0, expected=OUTPUT_LIMIT)
        self.execute(raw, capacity=MAX, expected=OUTPUT_LIMIT)

    def test_05_foreign_ranges_aliases_and_empty_ranges(self):
        raw = b'{"z":0,"a":1}'
        source, output = Buffer(raw), Buffer(32, fill=FILL)
        base = [source.ptr, source.size, output.ptr, output.size]
        for position in (0, 2):
            for pointer, size, status in [
                (C.c_void_p(1), MAX + 1, 1),
                (C.c_void_p(0), 1, 2),
                (C.c_void_p((1 << 64) - 8), 16, 3),
            ]:
                args = base.copy()
                args[position:position + 2] = [pointer, size]
                self.assertEqual(self.lib.pc_json_normalize_write(*args), status << 32)
                if position == 0:
                    self.assertEqual(self.lib.pc_json_normalize_size(*args[:2]), status << 32)
                self.assertEqual(output.bytes(), bytes([FILL]) * output.size)
        for pointer, size in [(source.ptr, source.size),
                              (C.c_void_p(source.ptr.value + 1), source.size - 1)]:
            self.assertEqual(self.lib.pc_json_normalize_write(source.ptr, source.size,
                                                             pointer, size), 4 << 32)
        self.assertEqual(source.bytes(), raw)
        self.assertEqual(self.lib.pc_json_normalize_size(None, 0), 0x80000001)
        self.assertEqual(self.lib.pc_json_normalize_write(None, 0, None, 0), 0x80000001)
        self.assertEqual(self.lib.pc_json_normalize_write(source.ptr, source.size,
                                                         None, 0), SMALL)
        expected = b'{"a":1,"z":0}'
        adjacent = Buffer(raw + bytes([FILL]) * len(expected))
        pointer = C.c_void_p(adjacent.ptr.value + len(raw))
        self.assertEqual(self.lib.pc_json_normalize_write(adjacent.ptr, len(raw),
                                                         pointer, len(expected)), len(expected))
        self.assertEqual(adjacent.bytes(), raw + expected)
        for buffer in (source, output, adjacent):
            buffer.assert_canaries()

    def test_06_unaligned_input_and_output(self):
        raw = b'{"z":[-0,1],"a":"\\u00e9\\ud83d\\ude00"}'
        _, expected = self.execute(raw)
        for offset in range(1, 8):
            source = Buffer(bytes([FILL]) * offset + raw)
            output = Buffer(offset + len(expected) + 19, fill=FILL)
            source_pointer = C.c_void_p(source.ptr.value + offset)
            output_pointer = C.c_void_p(output.ptr.value + offset)
            self.assertEqual(self.lib.pc_json_normalize_size(source_pointer, len(raw)),
                             len(expected))
            self.assertEqual(self.lib.pc_json_normalize_write(source_pointer, len(raw),
                                                             output_pointer,
                                                             len(expected) + 19), len(expected))
            self.assertEqual(source.bytes(), bytes([FILL]) * offset + raw)
            self.assertEqual(output.bytes(), bytes([FILL]) * offset + expected +
                             bytes([FILL]) * 19)
            source.assert_canaries()
            output.assert_canaries()

    def test_07_native_composition_receipt_and_generation(self):
        receipt = self.lib.hia_receipt
        modules = {entry['module'] for entry in receipt['inputs']}
        self.assertTrue({'protocol/json_forest', 'protocol/value_json',
                         'protocol/json_normalize'} <= modules)
        claims = receipt['artifacts']['shared']['claims']
        self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used', 'c_codegen_used', 'rust_codegen_used',
                    'llvm_codegen_used', 'assembler_used'):
            self.assertFalse(claims[key])
        subprocess.run([sys.executable, '-B', str(HIA_ROOT /
                        'protocol/generate_json_normalize.py'), '--check'],
                       check=True, capture_output=True, text=True)
        nm = shutil.which('nm')
        self.assertIsNotNone(nm)
        symbols = subprocess.check_output([nm, '-D', '--undefined-only',
                                           str(self.lib.hia_artifact)], text=True)
        imported = {line.split()[-1].split('@')[0] for line in symbols.splitlines() if line.strip()}
        self.assertEqual(imported, {'abort', 'calloc', 'free', 'memset', 'memcpy', 'memmove'})

    def test_08_every_allocation_failure_atomicity_and_erasure(self):
        compiler = shutil.which('cc') or shutil.which('gcc')
        self.assertIsNotNone(compiler)
        with tempfile.TemporaryDirectory(prefix='json-normalize-alloc-') as temporary:
            source, library = Path(temporary) / 'alloc.c', Path(temporary) / 'alloc.so'
            source.write_text(ALLOCATOR_C)
            subprocess.run([compiler, '-shared', '-fPIC', '-O2', '-Wall', '-Wextra',
                            '-Werror', str(source), '-o', str(library)],
                           check=True, capture_output=True, text=True)
            env = dict(os.environ, LD_PRELOAD=str(library),
                       PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
            result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()),
                                     '--allocation-probe'], env=env, capture_output=True,
                                    text=True, timeout=60)
            self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
            evidence = json.loads(result.stdout)
            type(self).allocation = evidence
            self.assertEqual(evidence['status'], 'PASS')
            self.assertGreaterEqual(evidence['fault_cases'], 300)
            self.assertEqual((evidence['live_owners'], evidence['dirty_frees']), (0, 0))


def allocator_source():
    for node in ast.parse((HERE / 'test_aws_sigv4_native.py').read_text()).body:
        if isinstance(node, ast.Assign) and any(isinstance(target, ast.Name) and
                target.id == 'ALLOCATOR_C' for target in node.targets):
            return ast.literal_eval(node.value).split('typedef uint64_t (*F4)')[0]
    raise ValueError('shared test allocator missing')


ALLOCATOR_C = allocator_source() + r'''
typedef uint64_t (*SW)(void*,uint64_t);
typedef uint64_t (*WW)(void*,uint64_t,void*,uint64_t);
uint64_t json_normalize_fault(void *fn,const uint64_t *a,uint64_t sizing,
                              uint64_t fail,uint64_t *stats) {
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t result=sizing?((SW)fn)((void*)(uintptr_t)a[0],a[1]):
  ((WW)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;
 stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''


def allocation_probe():
    lib = load_module('protocol/json_normalize')
    fault = C.CDLL(None).json_normalize_fault
    fault.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64,
                      C.c_uint64, C.POINTER(C.c_uint64)]
    fault.restype = C.c_uint64
    paths = faults = maximum_live = maximum_requests = 0
    samples = [b'null', b'true', b'0', b'-0', b'1.5', b'"secret"',
               b'{"x":[1,2],"\\u0078":{"s":"secret","n":-0}}',
               b'[true,false,null]', b'[]', b'{}', b'{"bad":}', b'1e9999',
               b'[' * 128 + b'0' + b']' * 128,
               b'[' + b','.join([b'null'] * (MAX // 48)) + b']',
               b'["' + b'x' * (MAX - 7) + b'",-0]']
    for raw in samples:
        for sizing in (False, True):
            for capacity in ([0] if sizing else [0, 128]):
                source, output = Buffer(raw), Buffer(capacity, fill=FILL)
                args = (C.c_uint64 * 4)(source.ptr.value, source.size,
                                       output.ptr.value, output.size)
                stats = (C.c_uint64 * 6)()
                entry = lib.pc_json_normalize_size if sizing else lib.pc_json_normalize_write
                fn = C.cast(entry, C.c_void_p)
                status = fault(fn, args, int(sizing), 0, stats)
                requests = stats[0]
                paths += 1
                maximum_live = max(maximum_live, stats[5])
                maximum_requests = max(maximum_requests, requests)
                assert stats[1] == stats[2] and stats[3] == stats[4] == 0, (raw, list(stats))
                if sizing or status > MAX:
                    assert output.bytes() == bytes([FILL]) * capacity
                assert source.bytes() == raw
                for fail in range(1, requests + 1):
                    C.memset(output.ptr, FILL, capacity)
                    failed = fault(fn, args, int(sizing), fail, stats)
                    faults += 1
                    assert failed in (FOREST_ALLOC, VALUE_ALLOC), (raw, sizing, fail, hex(failed))
                    if fail == requests and (status <= MAX or status in (SMALL, OUTPUT_LIMIT)):
                        assert failed == VALUE_ALLOC, (raw, sizing, fail, hex(failed))
                    assert stats[0] >= fail
                    assert stats[1] == stats[2] and stats[3] == stats[4] == 0, (raw, fail, list(stats))
                    assert output.bytes() == bytes([FILL]) * capacity, (raw, sizing, fail)
                    assert source.bytes() == raw
                    source.assert_canaries()
                    output.assert_canaries()
    print(json.dumps(dict(status='PASS', paths=paths, fault_cases=faults,
                          live_owners=0, dirty_frees=0, maximum_live=maximum_live,
                          maximum_requests=maximum_requests)), flush=True)


if __name__ == '__main__':
    if len(sys.argv) == 2 and sys.argv[1] == '--allocation-probe':
        allocation_probe()
    else:
        unittest.main()
