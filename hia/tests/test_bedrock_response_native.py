"""Original full-client response evidence and native bounded collector contracts."""
from pathlib import Path
import copy, ctypes as C, gzip, hashlib, json, os, shutil, struct, subprocess, sys, tempfile, unittest
from native import Buffer, HIA_ROOT, load_module
from bedrock_response_cases import cases, case, payload, response, wire
import bedrock_response_build_oracle as original

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
BAD, SMALL, ALLOC, PROFILE, INTERNAL = range(0x80001801, 0x80001806)
ZERO, MIME, RESPONSE_LIMIT, JSON, MISSING, OUTPUT_LIMIT, TRANSPORT, TIMEOUT, HTTP = range(0x80001810, 0x80001819)
FILL = b'\xa5'
ERRORS = {
    ZERO: 'invalid request: inference output limit must be positive',
    MIME: 'invalid stream: unexpected Bedrock content type',
    RESPONSE_LIMIT: 'invalid stream: Bedrock response exceeds configured limit',
    JSON: 'invalid stream: invalid Bedrock Converse JSON',
    MISSING: 'invalid stream: missing Bedrock Converse content',
    OUTPUT_LIMIT: 'invalid stream: Bedrock inference output exceeds configured limit',
    TRANSPORT: 'transport error: Bedrock request failed',
    TIMEOUT: 'completion timed out',
}


def arguments(*buffers): return [x for b in buffers for x in (b.ptr, b.size)]
def fixture(value=None):
    path = Path(os.environ.get('PIPECAT_BEDROCK_RESPONSE_FIXTURE', HERE / 'data/bedrock_response_original.json.gz'))
    return original.validate_fixture(value if value is not None else json.loads(gzip.decompress(path.read_bytes())))
def error(status, http=0):
    return f'HTTP status {http}: Bedrock rejected the request' if status == HTTP else ERRORS[status]
def carrier_boundary(value):
    # hyper rejects this sentinel Content-Length while decoding HTTP, before an
    # accepted response/header view exists. Native HTTP decoding is still OPEN.
    return value.get('declared_length') == (1 << 64) - 1


class BedrockResponseTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('services/bedrock_response'); cls.retained = fixture()
        path = os.environ.get('PIPECAT_BEDROCK_RESPONSE_ORACLE')
        cls.original = original.load(path) if path else None
        cls.calls = cls.paired = cls.pure = cls.live = 0
        cls.excluded = {}; cls.allocation = None

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(native_calls=cls.calls, original_collector_pairs=cls.paired,
            pure_text_pairs=cls.pure, fresh_original_converse_calls=cls.live,
            exclusions=cls.excluded, allocation=cls.allocation)), flush=True)

    def invoke(self, name, *args):
        type(self).calls += 1
        return getattr(self.lib, 'pc_bedrock_response_' + name)(*args)

    def collect(self, value, *, split=None):
        raw = payload(value); limit = value['max_response']; maximum = value['max_output']
        state, data = Buffer(151, fill=0xa5), Buffer(min(limit, MAX), fill=0xa5)
        meta, output = Buffer(31, fill=0xa5), Buffer(0)
        status = self.invoke('init', *arguments(state, data), limit, maximum)
        if status:
            self.assertEqual(state.bytes(), FILL * state.size); self.assertEqual(data.bytes(), FILL * data.size)
        else:
            self.assertEqual(state.bytes()[128:], FILL * 23); self.assertEqual(data.bytes(), b'\0' * data.size)
            framing = value['framing']; known = int(framing in ('length', 'truncated'))
            declared = value.get('declared_length', len(raw) + int(framing == 'truncated')) if known else 0
            mime = Buffer((value['content_type'] or '').encode())
            status = self.invoke('headers', *arguments(state, data), value['status'], *arguments(mime), known, declared)
            self.assertEqual(mime.bytes(), (value['content_type'] or '').encode()); mime.assert_canaries()
            width = split if split is not None else value['split']; width = width or MAX
            for at in range(0, len(raw), width):
                if status: break
                part = raw[at:at + width]; chunk = Buffer(part)
                before = state.bytes(), data.bytes()
                status = self.invoke('feed', *arguments(state, data, chunk))
                self.assertEqual(chunk.bytes(), part); chunk.assert_canaries()
                if status == PROFILE: self.assertEqual((state.bytes(), data.bytes()), before)
            if not status: status = self.invoke('eof', *arguments(state, data))
            if not status:
                before = state.bytes(), data.bytes()
                status = self.invoke('size', *arguments(state, data, meta))
                self.assertEqual((state.bytes(), data.bytes()), before)
                if status:
                    self.assertEqual(meta.bytes(), FILL * meta.size)
                    tiny = Buffer(0)
                    self.assertEqual(self.invoke('finish', *arguments(state, data, output, tiny)), status)
                    tiny.assert_canaries()
                else:
                    some, count = struct.unpack('<2Q', meta.bytes()[:16]); self.assertIn(some, (0, 1))
                    self.assertEqual(meta.bytes()[16:], FILL * 15)
                    output = Buffer(min(MAX, count + 19), fill=0xa5); written = Buffer(31, fill=0xa5)
                    self.assertEqual(self.invoke('finish', *arguments(state, data, output, written)), 0)
                    self.assertEqual(written.bytes(), meta.bytes()); written.assert_canaries()
                    self.assertEqual(output.bytes()[count:], FILL * (output.size - count))
                    self.assertEqual(data.bytes(), b'\0' * data.size)
                    fields = struct.unpack('<16Q', state.bytes()[:128]); self.assertEqual((fields[2], fields[3], fields[9], fields[10], fields[13]), (3, 0, some, count, 0))
                    actual = dict(ok=True, text=output.bytes()[:count].decode() if some else None)
        if status:
            actual = dict(profile=True) if status == PROFILE else dict(ok=False, error=error(status, value['status']))
            if status not in (ZERO, PROFILE):
                self.assertEqual(struct.unpack_from('<Q', state.bytes(), 16)[0], 4)
                self.assertEqual(data.bytes(), b'\0' * data.size)
            self.assertEqual(meta.bytes(), FILL * meta.size)
        for b in (state, data, meta, output): b.assert_canaries()
        self.assertEqual(state.bytes()[128:], FILL * 23)
        if status != ZERO:
            self.assertEqual(self.invoke('clear', *arguments(state, data)), 0)
            self.assertEqual(state.bytes()[:128], b'\0' * 128); self.assertEqual(state.bytes()[128:], FILL * 23)
            self.assertEqual(data.bytes(), b'\0' * data.size)
        return status, actual

    def text(self, raw, maximum, capacity=None, metacap=31):
        source, meta = Buffer(raw), Buffer(metacap, fill=0xa5)
        status = self.invoke('text_size', *arguments(source), maximum, *arguments(meta))
        if status:
            self.assertEqual(meta.bytes(), FILL * meta.size)
            out, second = Buffer(0), Buffer(0)
            self.assertEqual(self.invoke('text_write', *arguments(source), maximum, *arguments(out, second)), status)
            actual = dict(ok=False, error=error(status)) if status in ERRORS else None
        else:
            some, count = struct.unpack('<2Q', meta.bytes()[:16]); out = Buffer(min(MAX, count + 19) if capacity is None else capacity, fill=0xa5); second = Buffer(metacap, fill=0xa5)
            expected = SMALL if out.size < count else 0
            self.assertEqual(self.invoke('text_write', *arguments(source), maximum, *arguments(out, second)), expected)
            if expected:
                self.assertEqual(out.bytes(), FILL * out.size); self.assertEqual(second.bytes(), FILL * second.size); actual = None
            else:
                self.assertEqual(meta.bytes(), second.bytes()); self.assertEqual(out.bytes()[count:], FILL * (out.size - count))
                actual = dict(ok=True, text=out.bytes()[:count].decode() if some else None)
        self.assertEqual(source.bytes(), raw)
        for b in (source, meta, out, second): b.assert_canaries()
        return status, actual

    def test_01_original_full_client_response_pairs(self):
        for (label, value), row in zip(cases(), self.retained['observations'], strict=True):
            with self.subTest(label=label):
                if self.original:
                    self.assertEqual(original.observe(self.original, value), row['result']); type(self).live += 2
                if carrier_boundary(value):
                    type(self).excluded.setdefault('raw-http-content-length-parser-open', []).append(label)
                    self.assertEqual(row['result']['outcome'], dict(ok=False, error=ERRORS[TRANSPORT])); continue
                status, actual = self.collect(value)
                if len(payload(value)) > MAX:
                    self.assertEqual(status, PROFILE); self.assertEqual(row['result']['outcome'], dict(ok=True, text='ok'))
                    type(self).excluded.setdefault('body-over-1mib-profile', []).append(label); continue
                self.assertEqual(actual, row['result']['outcome']); type(self).paired += 1
        self.assertEqual(type(self).paired, 1105)
        self.assertEqual({k: len(v) for k, v in type(self).excluded.items()}, {'raw-http-content-length-parser-open': 3, 'body-over-1mib-profile': 2})

    def test_02_pure_text_after_complete_value_admission(self):
        for (label, value), row in zip(cases(), self.retained['observations'], strict=True):
            observed = row['result']['outcome']; raw = payload(value)
            if len(raw) > MAX: continue
            if not observed['ok'] and observed['error'] not in {ERRORS[n] for n in (ZERO, JSON, MISSING, OUTPUT_LIMIT)}: continue
            with self.subTest(label=label):
                self.assertEqual(self.text(raw, value['max_output'])[1], observed); type(self).pure += 1

    def sealed(self, raw, maximum=4096, capacity=None):
        capacity = len(raw) + 1 if capacity is None else capacity
        state, data = Buffer(151, fill=0xa5), Buffer(capacity, fill=0xa5)
        self.assertEqual(self.invoke('init', *arguments(state, data), capacity, maximum), 0)
        mime = Buffer(b'application/json'); chunk = Buffer(raw)
        self.assertEqual(self.invoke('headers', *arguments(state, data), 200, *arguments(mime), 1, len(raw)), 0)
        self.assertEqual(self.invoke('feed', *arguments(state, data, chunk)), 0)
        self.assertEqual(self.invoke('eof', *arguments(state, data)), 0)
        return state, data

    def test_03_capacity_atomicity_and_error_priority(self):
        good = response([{'text': '秘密\x00😀'}]); count = len('秘密\x00😀'.encode())
        for mcap in (0, 1, 15, 16, 31):
            for outcap in (0, count - 1, count, count + 19):
                source, out, meta = Buffer(good), Buffer(outcap, fill=0xa5), Buffer(mcap, fill=0xa5)
                expected = SMALL if mcap < 16 or outcap < count else 0
                status = self.invoke('text_write', *arguments(source), 4096, *arguments(out, meta))
                self.assertEqual(status, expected)
                if status: self.assertEqual((out.bytes(), meta.bytes()), (FILL * outcap, FILL * mcap))
                state, data = self.sealed(good); before = state.bytes(), data.bytes()
                out, meta = Buffer(outcap, fill=0xa5), Buffer(mcap, fill=0xa5)
                self.assertEqual(self.invoke('finish', *arguments(state, data, out, meta)), expected)
                if expected:
                    self.assertEqual((state.bytes(), data.bytes()), before)
                    self.assertEqual((out.bytes(), meta.bytes()), (FILL * outcap, FILL * mcap))
                    out, meta = Buffer(count), Buffer(16)
                    self.assertEqual(self.invoke('finish', *arguments(state, data, out, meta)), 0)
                    self.assertEqual(out.bytes(), '秘密\x00😀'.encode())
                for b in (source, state, data, out, meta): b.assert_canaries()
        for raw, maximum, expected in [(b'bad', 10, JSON), (b'{}', 10, MISSING), (good, 1, OUTPUT_LIMIT)]:
            source, out, meta = Buffer(raw), Buffer(0), Buffer(0)
            self.assertEqual(self.invoke('text_size', *arguments(source), maximum, *arguments(meta)), expected)
            self.assertEqual(self.invoke('text_write', *arguments(source), maximum, *arguments(out, meta)), expected)
            state, data = self.sealed(raw, maximum); before = state.bytes(), data.bytes()
            self.assertEqual(self.invoke('size', *arguments(state, data, meta)), expected)
            self.assertEqual((state.bytes(), data.bytes()), before)
            self.assertEqual(self.invoke('finish', *arguments(state, data, out, meta)), expected)
            self.assertEqual(data.bytes(), b'\0' * data.size)
        for sc, pc, limit, maximum, expected in [(0, 0, MAX, 0, ZERO), (127, 10, 10, 1, SMALL),
                (128, 9, 10, 1, SMALL), (0, 0, 0, 1, BAD), (128, MAX, (1 << 28) + 1, 1, BAD)]:
            state, data = Buffer(sc, fill=0xa5), Buffer(pc, fill=0xa5)
            self.assertEqual(self.invoke('init', *arguments(state, data), limit, maximum), expected)
            self.assertEqual((state.bytes(), data.bytes()), (FILL * sc, FILL * pc))
        for name in ('text_size', 'text_write'):
            source, out, meta = Buffer(b'\xff'), Buffer(0), Buffer(0)
            tail = arguments(out, meta) if name.endswith('write') else arguments(meta)
            self.assertEqual(self.invoke(name, *arguments(source), 0, *tail), ZERO)

    def test_04_state_validation_terminal_cleanup_and_retry(self):
        raw = response([{'text': 'secret'}]); state, data = self.sealed(raw)
        original_state, original_data = state.bytes(), data.bytes()
        changes = {0: 0, 1: 2, 2: 5, 3: data.size + 1, 4: data.size + 1, 5: 0,
                   6: 0, 7: JSON, 8: 600, 9: 2, 10: 1, 11: 2, 12: len(raw) - 1,
                   13: len(raw) + 1, 14: 1, 15: 1}
        for field, value in changes.items():
            damaged = bytearray(original_state); struct.pack_into('<Q', damaged, field * 8, value)
            s, p, out, meta = Buffer(damaged), Buffer(original_data), Buffer(32, fill=0xa5), Buffer(31, fill=0xa5)
            for name, tail in [('size', arguments(meta)), ('finish', arguments(out, meta)), ('eof', []), ('fail', [0])]:
                self.assertEqual(self.invoke(name, *arguments(s, p), *tail), BAD, (field, name))
                self.assertEqual((s.bytes(), p.bytes(), out.bytes(), meta.bytes()), (bytes(damaged), original_data, FILL * 32, FILL * 31))
            self.assertEqual(self.invoke('clear', *arguments(s, p)), 0)
            self.assertEqual(s.bytes()[:128], b'\0' * 128); self.assertEqual(p.bytes(), b'\0' * p.size)
        for phase in (0, 1):
            for kind, expected in ((0, TRANSPORT), (1, TIMEOUT)):
                state, data = Buffer(151, fill=0xa5), Buffer(256, fill=0xa5)
                self.assertEqual(self.invoke('init', *arguments(state, data), 256, 9), 0)
                if phase:
                    mime, chunk = Buffer(b'application/json'), Buffer(b'secret')
                    self.assertEqual(self.invoke('headers', *arguments(state, data), 200, *arguments(mime), 0, 0), 0)
                    self.assertEqual(self.invoke('feed', *arguments(state, data, chunk)), 0)
                before = state.bytes(), data.bytes()
                self.assertEqual(self.invoke('fail', *arguments(state, data), 2), BAD)
                self.assertEqual((state.bytes(), data.bytes()), before)
                self.assertEqual(self.invoke('fail', *arguments(state, data), kind), expected)
                self.assertEqual(data.bytes(), b'\0' * data.size)
                meta, out = Buffer(0), Buffer(0)
                self.assertEqual(self.invoke('size', *arguments(state, data, meta)), expected)
                self.assertEqual(self.invoke('finish', *arguments(state, data, out, meta)), expected)
        state, data = Buffer(128), Buffer(256); chunk, mime, out, meta = Buffer(raw), Buffer(b'application/json'), Buffer(9), Buffer(16)
        self.assertEqual(self.invoke('init', *arguments(state, data), 256, 9), 0)
        for name, tail in [('feed', arguments(chunk)), ('eof', []), ('size', arguments(meta)), ('finish', arguments(out, meta))]:
            before = state.bytes(), data.bytes()
            self.assertEqual(self.invoke(name, *arguments(state, data), *tail), BAD)
            self.assertEqual((state.bytes(), data.bytes()), before)
        self.assertEqual(self.invoke('headers', *arguments(state, data), 200, *arguments(mime), 0, 0), 0)
        self.assertEqual(self.invoke('feed', *arguments(state, data, chunk)), 0)
        self.assertEqual(self.invoke('eof', *arguments(state, data)), 0)
        before = state.bytes(), data.bytes()
        self.assertEqual(self.invoke('feed', *arguments(state, data, chunk)), BAD)
        self.assertEqual((state.bytes(), data.bytes()), before)
        self.assertEqual(self.invoke('finish', *arguments(state, data, out, meta)), 0)
        before = state.bytes(), data.bytes()
        self.assertEqual(self.invoke('finish', *arguments(state, data, out, meta)), BAD)
        self.assertEqual((state.bytes(), data.bytes()), before)

    def test_05_foreign_preflight_unaligned_and_borrow_lifetimes(self):
        raw = response([{'text': 'a\x00😀'}])
        for offset in range(1, 8):
            buffers = [Buffer(FILL * offset + FILL * n) for n in (151, 256, 31, 32)]
            state, data, meta, out = buffers
            def args(*which):
                return [x for b in which for x in (C.c_void_p(b.ptr.value + offset), b.size - offset)]
            self.assertEqual(self.invoke('init', *args(state, data), 256, 32), 0)
            mime = Buffer(b'application/json')
            self.assertEqual(self.invoke('headers', *args(state, data), 200, *arguments(mime), 1, len(raw)), 0)
            C.memset(mime.ptr, 0xdd, mime.size)
            for part in (raw[:7], raw[7:]):
                chunk = Buffer(part)
                self.assertEqual(self.invoke('feed', *args(state, data), *arguments(chunk)), 0)
                C.memset(chunk.ptr, 0xdd, chunk.size)
            self.assertEqual(self.invoke('eof', *args(state, data)), 0)
            self.assertEqual(self.invoke('finish', *args(state, data, out, meta)), 0)
            self.assertEqual(out.bytes()[offset:offset + 6], b'a\0\xf0\x9f\x98\x80')
            self.assertEqual(data.bytes()[offset:], b'\0' * 256)
            for b in buffers: self.assertEqual(b.bytes()[:offset], FILL * offset); b.assert_canaries()
        s, p, src, o, m, ct = [Buffer(n, fill=0xa5) for n in (151, 256, 100, 32, 31, 16)]
        contracts = [
            ('init', arguments(s, p) + [256, 1], [0, 2]),
            ('headers', arguments(s, p) + [200] + arguments(ct) + [0, 0], [0, 2, 5]),
            ('feed', arguments(s, p, src), [0, 2, 4]), ('eof', arguments(s, p), [0, 2]),
            ('size', arguments(s, p, m), [0, 2, 4]), ('finish', arguments(s, p, o, m), [0, 2, 4, 6]),
            ('fail', arguments(s, p) + [0], [0, 2]), ('clear', arguments(s, p), [0, 2]),
            ('text_size', arguments(src) + [1] + arguments(m), [0, 3]),
            ('text_write', arguments(src) + [1] + arguments(o, m), [0, 3, 5]),
        ]
        for name, args, positions in contracts:
            for at in positions:
                for pointer, extent, wanted in [(1, MAX + 1, 1), (0, 1, 2), ((1 << 64) - 8, 16, 3)]:
                    changed = args.copy(); changed[at:at + 2] = [C.c_void_p(pointer), extent]
                    self.assertEqual(self.invoke(name, *changed), wanted << 32, (name, at, wanted))
            for i, at in enumerate(positions):
                for other in positions[i + 1:]:
                    changed = args.copy(); changed[other:other + 2] = args[at:at + 2]
                    self.assertEqual(self.invoke(name, *changed), 4 << 32, (name, at, other))
        for b in (s, p, src, o, m, ct): self.assertEqual(b.bytes(), FILL * b.size); b.assert_canaries()

    def test_06_regeneration_native_budget_and_original_binding(self):
        result = subprocess.run([sys.executable, '-B', str(HIA_ROOT / 'services/generate_bedrock_response.py'), '--check'], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = self.lib.hia_receipt
        self.assertEqual((receipt['functions'], receipt['operations']), (68, 2967))
        self.assertEqual(len(receipt['borrowed_exports']), 10)
        claims = receipt['artifacts']['shared']['claims']; self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used', 'c_codegen_used', 'rust_codegen_used', 'llvm_codegen_used', 'assembler_used'): self.assertFalse(claims[key])
        for what in ('output', 'input', 'support', 'source', 'execution'):
            changed = copy.deepcopy(self.retained)
            if what == 'output': changed['observations'][0]['result']['outcome'] = dict(ok=True, text='forged')
            elif what == 'input': changed['observations'][0]['input_sha256'] = '0' * 64
            elif what == 'support': changed['receipt']['support_sha256']['bedrock_response_cases.py'] = '0' * 64
            elif what == 'source': changed['receipt']['source_snapshot'][0]['sha256'] = '0' * 64
            else: changed['receipt']['execution']['observations_sha256'] = '0' * 64
            with self.assertRaises(ValueError): fixture(changed)

    def test_07_protected_page_boundaries_and_released_borrows(self):
        result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), '--guard-probe'],
            capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
        value = json.loads(result.stdout); self.assertEqual(value['status'], 'PASS')
        self.assertGreaterEqual(value['native_calls'], 50)

    def test_08_every_allocation_failure_erases_private_owners(self):
        compiler = shutil.which('cc') or shutil.which('gcc'); self.assertIsNotNone(compiler)
        with tempfile.TemporaryDirectory(prefix='bedrock-response-alloc-') as directory:
            source, library = Path(directory) / 'alloc.c', Path(directory) / 'alloc.so'; source.write_text(allocator_source())
            subprocess.run([compiler, '-shared', '-fPIC', '-O2', '-Wall', '-Wextra', '-Werror', str(source), '-o', str(library)],
                capture_output=True, text=True, check=True)
            env = dict(os.environ, LD_PRELOAD=str(library), PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
            result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), '--allocation-probe'],
                env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
            value = json.loads(result.stdout); type(self).allocation = value
            self.assertEqual(value['status'], 'PASS'); self.assertGreater(value['fault_cases'], 500)
            self.assertEqual(value['maximum_live'], 4)


def allocator_source():
    from test_context_value_native import allocator_source as shared
    return shared() + r'''
typedef uint64_t (*TSZ)(void*,uint64_t,uint64_t,void*,uint64_t);
typedef uint64_t (*TWR)(void*,uint64_t,uint64_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*OSZ)(void*,uint64_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*OFN)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t response_fault(void *fn,const uint64_t *a,uint64_t mode,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;uint64_t result;
 if(mode==0)result=((TSZ)fn)((void*)(uintptr_t)a[0],a[1],a[2],(void*)(uintptr_t)a[5],a[6]);
 else if(mode==1)result=((TWR)fn)((void*)(uintptr_t)a[0],a[1],a[2],(void*)(uintptr_t)a[3],a[4],(void*)(uintptr_t)a[5],a[6]);
 else if(mode==2)result=((OSZ)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(void*)(uintptr_t)a[6],a[7]);
 else result=((OFN)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''


def allocation_probe():
    lib = load_module('services/bedrock_response'); fault = C.CDLL(None).response_fault
    fault.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64, C.c_uint64, C.POINTER(C.c_uint64)]; fault.restype = C.c_uint64
    samples = [b'', b'{', b'{}', b'null', response([]), response([{'text': ''}]),
        response([None, {}, {'text': 0}, {'text': 'secret\x00😀'}, {'text': 'later'}]),
        response([{'text': 'first too long'}, {'text': 'x'}]),
        b'{"output":{"message":{"content":[{"text":"old","te\\u0078t":"new"}]}}}',
        b'{"output":{"message":{"content":[{"text":"ok"}]}},"x":1e9999}',
        b'[' * 128 + b'0' + b']' * 128,
        b'{"output":{"message":{"content":[' + b','.join([b'{"text":""}'] * 20) + b',{"text":"end"}]}}}']
    paths = faults = peak = 0
    for raw in samples:
        for maximum in (0, 1, 4096):
            for mode in range(4):
                if mode >= 2 and not maximum: continue
                for small in (False, True):
                    source, state, data = Buffer(raw), Buffer(128), Buffer(len(raw) + 1)
                    output, meta = Buffer(0 if small else 4096, fill=0xa5), Buffer(0 if small else 16, fill=0xa5)
                    if mode >= 2:
                        assert lib.pc_bedrock_response_init(*arguments(state, data), data.size, maximum) == 0
                        mime = Buffer(b'application/json')
                        assert lib.pc_bedrock_response_headers(*arguments(state, data), 200, *arguments(mime), 1, len(raw)) == 0
                        assert lib.pc_bedrock_response_feed(*arguments(state, data, source)) == 0
                        assert lib.pc_bedrock_response_eof(*arguments(state, data)) == 0
                        values = [state.ptr.value, state.size, data.ptr.value, data.size, output.ptr.value, output.size, meta.ptr.value, meta.size]
                    else: values = [source.ptr.value, source.size, maximum, output.ptr.value, output.size, meta.ptr.value, meta.size, 0]
                    args = (C.c_uint64 * 8)(*values); stats = (C.c_uint64 * 6)()
                    fn = C.cast(getattr(lib, 'pc_bedrock_response_' + ['text_size', 'text_write', 'size', 'finish'][mode]), C.c_void_p)
                    buffers = [source, state, data, output, meta]; before = [b.bytes() for b in buffers]
                    status = fault(fn, args, mode, 0, stats); requests = stats[0]; paths += 1; peak = max(peak, stats[5])
                    assert stats[1] == stats[2] and stats[3] == stats[4] == 0, (mode, hex(status), list(stats))
                    if status: assert output.bytes() == before[3] and meta.bytes() == before[4]
                    for failure in range(1, requests + 1):
                        for b, previous in zip(buffers, before): C.memmove(b.ptr, previous, b.size)
                        status = fault(fn, args, mode, failure, stats); faults += 1
                        assert status == ALLOC, (mode, failure, hex(status), list(stats))
                        assert [b.bytes() for b in buffers] == before, (mode, failure, 'public bytes changed')
                        assert stats[1] == stats[2] and stats[3] == stats[4] == 0, (mode, failure, list(stats))
                        for b in buffers: b.assert_canaries()
    print(json.dumps(dict(status='PASS', paths=paths, fault_cases=faults, maximum_live=peak, live_owners=0, dirty_frees=0)), flush=True)


def guard_probe():
    lib = load_module('services/bedrock_response'); system = C.CDLL(None, use_errno=True); page = os.sysconf('SC_PAGE_SIZE')
    system.mmap.argtypes = [C.c_void_p, C.c_size_t, C.c_int, C.c_int, C.c_int, C.c_long]; system.mmap.restype = C.c_void_p
    system.mprotect.argtypes = [C.c_void_p, C.c_size_t, C.c_int]; system.mprotect.restype = C.c_int
    system.munmap.argtypes = [C.c_void_p, C.c_size_t]; system.munmap.restype = C.c_int
    class Guard:
        def __init__(self, data, readonly=False):
            raw = FILL * data if isinstance(data, int) else data; self.size = len(raw)
            self.middle = ((self.size + page - 1) // page) * page; self.total = self.middle + 2 * page
            self.base = system.mmap(None, self.total, 3, 0x22, -1, 0)
            assert self.base not in (None, (1 << 64) - 1)
            self.ptr = C.c_void_p(self.base + page + self.middle - self.size)
            assert system.mprotect(self.base, page, 0) == 0
            assert system.mprotect(self.base + page + self.middle, page, 0) == 0
            if self.size: C.memmove(self.ptr, raw, self.size)
            if readonly and self.middle: assert system.mprotect(self.base + page, self.middle, 1) == 0
        def bytes(self): return C.string_at(self.ptr, self.size)
        def revoke(self):
            if self.middle: assert system.mprotect(self.base + page, self.middle, 0) == 0
        def close(self): assert system.munmap(self.base, self.total) == 0
    calls = 0
    samples = [(b'', 32, JSON), (b'{}', 32, MISSING), (response([]), 32, 0),
        (response([{'text': 'safe'}]), 32, 0), (response([{'text': 'é😀'}]), 32, 0),
        (response([{'text': 'large'}]), 1, OUTPUT_LIMIT), (b'\xff', 0, ZERO)]
    for raw, maximum, expected in samples:
        src, meta, out = Guard(raw, True), Guard(16), Guard(32 if expected == 0 else 0)
        assert lib.pc_bedrock_response_text_size(*arguments(src), maximum, *arguments(meta)) == expected; calls += 1
        assert lib.pc_bedrock_response_text_write(*arguments(src), maximum, *arguments(out, meta)) == expected; calls += 1
        assert src.bytes() == raw
        state, data, mime = Guard(128), Guard(max(1, len(raw))), Guard(b'application/json', True)
        actual = lib.pc_bedrock_response_init(*arguments(state, data), data.size, maximum); calls += 1
        if not maximum: assert actual == ZERO
        else:
            assert actual == 0
            assert lib.pc_bedrock_response_headers(*arguments(state, data), 200, *arguments(mime), 1, len(raw)) == 0; calls += 1
            assert lib.pc_bedrock_response_feed(*arguments(state, data, src)) == 0; calls += 1
            src.revoke(); mime.revoke()
            assert lib.pc_bedrock_response_eof(*arguments(state, data)) == 0; calls += 1
            assert lib.pc_bedrock_response_size(*arguments(state, data, meta)) == expected; calls += 1
            assert lib.pc_bedrock_response_finish(*arguments(state, data, out, meta)) == expected; calls += 1
            assert data.bytes() == b'\0' * data.size
            assert lib.pc_bedrock_response_clear(*arguments(state, data)) == 0; calls += 1
        for b in (src, meta, out, state, data, mime): b.close()
    print(json.dumps(dict(status='PASS', native_calls=calls, cases=len(samples), guard_pages=True, revoked_input_borrows=True)), flush=True)


if __name__ == '__main__':
    if sys.argv[1:] == ['--allocation-probe']: allocation_probe()
    elif sys.argv[1:] == ['--guard-probe']: guard_probe()
    else: unittest.main()
