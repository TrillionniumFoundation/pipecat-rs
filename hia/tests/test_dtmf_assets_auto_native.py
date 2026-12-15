"""Optional phase-bank ownership, native fallback and retained-state controls."""
from __future__ import annotations
import copy
import ctypes as C
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import unittest
from native import Buffer, HIA_ROOT, load_module
import dtmf_assets_auto_fixture as controls
from test_dtmf_assets_native import PACK_PATH, retained_specs

HERE = Path(__file__).resolve().parent


class DtmfAssetsAutoNativeTests(unittest.TestCase):
    def test_01_exact_shared_function_partition_and_exports(self):
        for name in ('generate_dtmf_assets_runtime.py', 'generate_sinc_cached_kernel.py'):
            subprocess.run([sys.executable, '-I', '-B', str(HIA_ROOT / 'audio' / name), '--check'],
                           capture_output=True, text=True, check=True)
        def functions(path):
            source = path.read_text()
            return {body[3:body.index('(')]: body for body in
                    re.findall(r'^fn \w+\([^\n]*\n.*?^end\n', source, re.M | re.S)}
        original = functions(HIA_ROOT / 'audio/sinc_cached_stream.unsplit.hia.in')
        moved = functions(HIA_ROOT / 'audio/sinc_cached_kernel.hia')
        remaining = functions(HIA_ROOT / 'audio/sinc_cached_stream.hia')
        self.assertFalse(moved.keys() & remaining.keys())
        self.assertEqual(original, moved | remaining)
        direct = functions(HIA_ROOT / 'audio/dtmf_assets.direct.hia.in')
        common = functions(HIA_ROOT / 'audio/dtmf_assets_core.hia')
        self.assertEqual(len(common), 12)
        self.assertEqual(common, {name: direct[name] for name in common})
        lib = load_module('audio/dtmf_assets')
        self.assertLessEqual(lib.hia_receipt['functions'], 128)
        self.assertEqual(lib.hia_receipt['borrowed_exports'], [[name, 1 << 20] for name in
            ('pc_dtmf_asset_verify', 'pc_dtmf_asset_info', 'pc_dtmf_asset_wav', 'pc_dtmf_asset_load')])
        self.assertIn('audio/sinc_cached_kernel', [x['module'] for x in lib.hia_receipt['inputs']])
        self.assertNotIn('audio/sinc_cached_stream', [x['module'] for x in lib.hia_receipt['inputs']])

    def test_02_retained_native_output_binding_rejects_mutations(self):
        data = json.loads(controls.FIXTURE.read_text())
        controls.validate(data, retained_specs())
        mutations = []
        for field in ('state_sha256', 'work_sha256', 'output_sha256', 'pcm_sha256'):
            item = copy.deepcopy(data)
            item['cases'][0][field] = '00' * 32
            mutations.append(item)
        item = copy.deepcopy(data); item['cases'][0]['status'] += 2; mutations.append(item)
        item = copy.deepcopy(data); item['cases'].pop(); mutations.append(item)
        item = copy.deepcopy(data); item['pack_sha256'] = '00' * 32; mutations.append(item)
        item = copy.deepcopy(data); item['baseline_receipt']['source_sha256'] = '00' * 32; mutations.append(item)
        item = copy.deepcopy(data); item['status'] = 'RUNNING'; mutations.append(item)
        if 'recovery' in data:
            item = copy.deepcopy(data); item['recovery']['completed_cases'] -= 1; mutations.append(item)
            item = copy.deepcopy(data); item['recovery']['partial_sha256'] = '00' * 32; mutations.append(item)
            item = copy.deepcopy(data); item['recovery']['recorder_sha256'] = '00' * 32; mutations.append(item)
        for item in mutations:
            with self.assertRaises(ValueError):
                controls.validate(item, retained_specs())

    def test_03_optional_allocation_failures_and_owner_erasure(self):
        with tempfile.TemporaryDirectory(prefix='dtmf-owner-probe-') as temporary:
            directory = Path(temporary)
            source, library = directory / 'probe.c', directory / 'probe.so'
            source.write_text(ALLOCATOR_C)
            subprocess.run([os.environ.get('CC', 'cc'), '-shared', '-fPIC', '-O2', '-fno-builtin', '-Wall',
                '-Wextra', '-Werror', str(source), '-o', str(library)],
                capture_output=True, text=True, check=True)
            env = dict(os.environ, LD_PRELOAD=str(library))
            result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), '--allocation-probe'],
                env=env, capture_output=True, text=True, timeout=300)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            evidence = json.loads(result.stdout)
            self.assertEqual(evidence['status'], 'PASS')
            self.assertEqual(evidence['fault_cases'], 3)
            self.assertEqual(evidence['admission_refusals'], 9)
            self.assertEqual(evidence['dirty_frees'], 0)
            print(json.dumps(evidence, sort_keys=True), flush=True)


# Test-only libc interception. The wrapper arms one native call; Python and
# compilation run outside the observed allocation region. No production math,
# input decoding, state handling or cache construction occurs in this shim.
ALLOCATOR_C = r"""
#include <stddef.h>
#include <stdint.h>
extern void *__libc_malloc(size_t);
extern void *__libc_calloc(size_t,size_t);
extern void __libc_free(void *);
static __thread int armed;
static __thread uint64_t fail_at, requests, allocated, freed, dirty, live, peak;
static __thread void *ptrs[8];
static __thread size_t sizes[8];
static void track(void *p,size_t n) {
    if (!p) return;
    for(int i=0;i<8;i++) if(!ptrs[i]) {
        ptrs[i]=p;sizes[i]=n;allocated++;live++;if(live>peak)peak=live;return;
    }
    __builtin_trap();
}
void *malloc(size_t n) {
    if(!armed)return __libc_malloc(n);
    requests++;if(fail_at && requests==fail_at)return NULL;
    void *p=__libc_malloc(n);track(p,n);return p;
}
void *calloc(size_t n,size_t s) {
    if(!armed)return __libc_calloc(n,s);
    requests++;if(fail_at && requests==fail_at)return NULL;
    void *p=__libc_calloc(n,s);track(p,n*s);return p;
}
void free(void *p) {
    if(armed && p)for(int i=0;i<8;i++)if(ptrs[i]==p) {
        const volatile unsigned char *v=(const volatile unsigned char *)p;
        for(size_t j=0;j<sizes[i];j++)if(v[j]){dirty++;break;}
        ptrs[i]=NULL;sizes[i]=0;freed++;live--;break;
    }
    __libc_free(p);
}
typedef uint64_t (*F)(void*,uint64_t,uint32_t,uint32_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t dtmf_fault_call(void *fn,const uint64_t *a,uint64_t fail,uint64_t *stats) {
    for(int i=0;i<8;i++){ptrs[i]=NULL;sizes[i]=0;}
    fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
    uint64_t result=((F)fn)((void*)(uintptr_t)a[0],a[1],(uint32_t)a[2],(uint32_t)a[3],
        (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9]);
    armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
    return result;
}
uint64_t dtmf_probe_dirty_free(void) {
    for(int i=0;i<8;i++){ptrs[i]=NULL;sizes[i]=0;}
    fail_at=requests=allocated=freed=dirty=live=peak=0;armed=1;
    volatile unsigned char *p=(volatile unsigned char *)malloc(17);
    if(!p)__builtin_trap();
    p[16]=7;free((void *)p);armed=0;
    return requests==1 && allocated==1 && freed==1 && dirty==1 && live==0;
}
"""


def allocation_probe():
    lib = load_module('audio/dtmf_assets')
    witnesses = {(x['input']['key'], x['input']['rate']): x for x in controls.load(retained_specs())}
    observer = C.CDLL(None)
    calibration = observer.dtmf_probe_dirty_free
    calibration.argtypes = []
    calibration.restype = C.c_uint64
    assert calibration() == 1, 'allocator dirty-free observer did not detect its positive control'
    shim = observer.dtmf_fault_call
    shim.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64, C.POINTER(C.c_uint64)]
    shim.restype = C.c_uint64
    original = PACK_PATH.read_bytes()
    observations = []
    def invoke(key, rate, fail, *, raw=original, capacity=None, expected=None, requests=1):
        ns, no = lib.pc_dtmf_asset_state_bytes(rate), lib.pc_dtmf_asset_output_bytes(rate)
        sizes = [ns + 13 if ns < 0x80000000 else 305, no + 17 if no < 0x80000000 else 16017, 112]
        if capacity is not None:
            sizes[capacity[0]] = capacity[1]
        pack, state, out, work = Buffer(raw), Buffer(sizes[0], fill=0x55), Buffer(sizes[1], fill=0xCC), Buffer(bytes((i*29+7)%256 for i in range(sizes[2])))
        buffers = (pack, state, out, work)
        before = [b.bytes() for b in buffers]
        args = (C.c_uint64 * 10)(pack.ptr.value, pack.size, key, rate, state.ptr.value, state.size,
                                out.ptr.value, out.size, work.ptr.value, work.size)
        stats = (C.c_uint64 * 6)()
        status = shim(C.cast(lib.pc_dtmf_asset_load, C.c_void_p), args, fail, stats)
        assert stats[0] == requests, (key, rate, status, list(stats))
        assert stats[1] == stats[2] and stats[3] == 0 and stats[4] == 0, list(stats)
        assert stats[5] <= 1, list(stats)
        for b in buffers:
            b.assert_canaries()
        if expected is not None:
            assert status == expected, (status, expected)
            assert [b.bytes() for b in buffers] == before
        else:
            controls.compare(witnesses[(key, rate)], state.bytes(), out.bytes(), work.bytes(), status)
            assert pack.bytes() == raw
            assert list(stats) == ([1, 0, 0, 0, 0, 0] if fail else
                ([1, 1, 1, 0, 0, 1] if requests else [0, 0, 0, 0, 0, 0])), list(stats)
        observations.append(dict(key=key, rate=rate, fail_at=fail, status=status, stats=list(stats)))
    for key, rate in ((0, 16000), (0, 125), (3, 4000)):
        invoke(key, rate, 0)
        invoke(key, rate, 1)
    invoke(11, 8000, 0, requests=0)
    invoke(4, 8001, 0, requests=0)
    invoke(12, 16000, 0, expected=0x80000001, requests=0)
    invoke(0, 16000, 0, raw=original[:-1], expected=0x80000004, requests=0)
    malformed = bytearray(original); malformed[0] ^= 1
    invoke(0, 16000, 0, raw=bytes(malformed), expected=0x80000006, requests=0)
    invoke(0, 0, 0, expected=0x80000003, requests=0)
    invoke(0, 124, 0, expected=0x80000005, requests=0)
    for index, size in ((0, 0), (1, 0), (2, 95)):
        invoke(0, 16000, 0, capacity=(index, size), expected=0x80000002, requests=0)
    corrupted = bytearray(original); corrupted[-1] ^= 1
    invoke(0, 16000, 0, raw=bytes(corrupted), expected=0x80000004, requests=0)
    print(json.dumps(dict(status='PASS', fault_cases=3, admission_refusals=9,
                         dirty_frees=0, observations=observations), sort_keys=True))


if __name__ == '__main__':
    if sys.argv[1:] == ['--allocation-probe']:
        allocation_probe()
    else:
        unittest.main()
