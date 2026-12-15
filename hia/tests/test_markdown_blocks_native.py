"""Independent original/native review of the two public Markdown block methods."""
from pathlib import Path
import copy, ctypes as C, gzip, hashlib, json, os, struct, subprocess, sys, unittest
from native import Buffer, HIA_ROOT, load_module
from markdown_blocks_cases import cases
import markdown_blocks_build_oracle as original

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
BAD, STATE, SMALL = 0x80001a01, 0x80001a02, 0x80001a03
FILL = b'\xa5'
OPS = {'code': 0, 'tables': 1, 'interrupt': 2, 'reset': 3}

def arguments(*buffers): return [x for b in buffers for x in (b.ptr, b.size)]
def fixture(value=None):
    path = Path(os.environ.get('PIPECAT_MARKDOWN_BLOCKS_FIXTURE', HERE / 'data/markdown_blocks_original.json.gz'))
    return original.validate_fixture(value if value is not None else json.loads(gzip.decompress(path.read_bytes())))
def state_bytes(flags=0): return struct.pack('<8I', 0x314b424d, 1, flags, 0, 0, 0, 0, 0)

class MarkdownBlocksTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('text/markdown_blocks'); cls.calls = cls.traces = cls.operations = cls.fresh = 0
        cls.excluded = []; cls.states = set(); cls.guard = None
        path = os.environ.get('PIPECAT_MARKDOWN_BLOCKS_ORACLE')
        cls.oracle = original.load(path) if path else None
    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(native_calls=cls.calls, paired_traces=cls.traces, paired_operations=cls.operations,
            fresh_original_trace_calls=cls.fresh, profile_excluded_traces=cls.excluded,
            observed_native_flags=sorted(cls.states), protected_pages=cls.guard)), flush=True)
    def invoke(self, name, *args):
        type(self).calls += 1
        return getattr(self.lib, 'pc_markdown_blocks_' + name)(*args)
    def initialized(self):
        state = Buffer(47, fill=0xa5)
        self.assertEqual(self.invoke('init', *arguments(state)), 0)
        self.assertEqual(state.bytes(), state_bytes() + FILL * 15)
        state.assert_canaries(); return state
    def operation(self, state, op, raw, expected):
        source, work, meta = Buffer(raw), Buffer(min(MAX, len(raw) + 17), fill=0xa5), Buffer(29, fill=0xa5)
        before = state.bytes()
        self.assertEqual(self.invoke('size', *arguments(state), op, *arguments(source, work, meta)), 0)
        self.assertEqual(state.bytes(), before); self.assertEqual(source.bytes(), raw)
        count, reserved, flags, version = struct.unpack('<4I', meta.bytes()[:16])
        self.assertEqual((reserved, version), (0, 1)); self.assertIn(flags, range(5))
        self.assertEqual(meta.bytes()[16:], FILL * 13)
        want = b'' if expected is None else expected.encode()
        self.assertEqual(count, len(want)); self.assertLessEqual(count, len(raw))
        output, written = Buffer(min(MAX, count + 19), fill=0xa5), Buffer(29, fill=0xa5)
        self.assertEqual(self.invoke('write', *arguments(state), op, *arguments(source, work, output, written)), 0)
        self.assertEqual(output.bytes()[:count], want); self.assertEqual(output.bytes()[count:], FILL * (output.size - count))
        self.assertEqual(meta.bytes(), written.bytes()); self.assertEqual(state.bytes(), state_bytes(flags) + FILL * 15)
        self.assertEqual(source.bytes(), raw); self.assertEqual(work.bytes()[len(raw):], FILL * (work.size - len(raw)))
        snap = Buffer(43, fill=0xa5)
        self.assertEqual(self.invoke('snapshot', *arguments(state, snap)), 0)
        self.assertEqual(snap.bytes(), state_bytes(flags) + FILL * 11)
        type(self).states.add(flags)
        for b in (state, source, work, output, meta, written, snap): b.assert_canaries()
    def test_01_unchanged_public_methods_original_differential(self):
        evidence = fixture()
        for (label, value), row in zip(cases(), evidence['observations'], strict=True):
            with self.subTest(label=label):
                if self.oracle:
                    self.assertEqual(original.observe(self.oracle, value), row['result']); type(self).fresh += 2
                if any(len(op) == 2 and len(op[1].encode()) > MAX for op in value['ops']):
                    type(self).excluded.append(label)
                    self.assertTrue(row['result']['ok']); self.assertEqual(len(row['result']['outputs'][0].encode()), MAX + 1)
                    state, work, output, meta = self.initialized(), Buffer(0), Buffer(0), Buffer(16, fill=0xa5)
                    before = state.bytes(), output.bytes(), meta.bytes()
                    for mode in ('size', 'write'):
                        tail = arguments(work, output, meta) if mode == 'write' else arguments(work, meta)
                        self.assertEqual(self.invoke(mode, *arguments(state), OPS[value['ops'][0][0]], C.c_void_p(1), MAX + 1, *tail), 1 << 32)
                        self.assertEqual((state.bytes(), output.bytes(), meta.bytes()), before)
                    continue
                state = self.initialized()
                for op, expected in zip(value['ops'], row['result']['outputs'], strict=True):
                    raw = op[1].encode() if len(op) == 2 else b''
                    self.operation(state, OPS[op[0]], raw, expected); type(self).operations += 1
                type(self).traces += 1
        self.assertEqual(type(self).traces, 2484)
        self.assertEqual(type(self).operations, sum(len(v['ops']) for _, v in cases()) - 16)
        self.assertEqual(len(type(self).excluded), 2)
        self.assertEqual(type(self).states, set(range(5)))

    def test_02_all_capacity_failures_leave_public_results_atomic(self):
        samples = [(0, 0, b'prefix```pending'), (0, 1, b'prefix<table>pending'),
                   (1, 0, b'```tail'), (2, 1, b'head</table>tail'),
                   (3, 0, b'``` tail '), (4, 0, b' unchanged '), (4, 3, b''), (3, 2, b'')]
        for flags, op, raw in samples:
            before = state_bytes(flags) + FILL * 15
            state, source, work, meta = Buffer(before), Buffer(raw), Buffer(len(raw)), Buffer(16)
            self.assertEqual(self.invoke('size', *arguments(state), op, *arguments(source, work, meta)), 0)
            count, _, next_flags, _ = struct.unpack('<4I', meta.bytes())
            for mcap in (0, 1, 15, 16, 31):
                for wcap in sorted({0, max(0, len(raw) - 1), len(raw)}):
                    s, p, w, m = Buffer(before), Buffer(raw), Buffer(wcap, fill=0xa5), Buffer(mcap, fill=0xa5)
                    expected = SMALL if mcap < 16 or wcap < len(raw) else 0
                    self.assertEqual(self.invoke('size', *arguments(s), op, *arguments(p, w, m)), expected)
                    self.assertEqual(s.bytes(), before); self.assertEqual(p.bytes(), raw)
                    if expected: self.assertEqual(m.bytes(), FILL * mcap)
                    else: self.assertEqual(m.bytes()[:16], struct.pack('<4I', count, 0, next_flags, 1))
                    for b in (s, p, w, m): b.assert_canaries()
                    for ocap in sorted({0, max(0, count - 1), count, count + 3}):
                        s, p, w, o, m = Buffer(before), Buffer(raw), Buffer(wcap, fill=0xa5), Buffer(ocap, fill=0xa5), Buffer(mcap, fill=0xa5)
                        expected = SMALL if mcap < 16 or wcap < len(raw) or ocap < count else 0
                        status = self.invoke('write', *arguments(s), op, *arguments(p, w, o, m))
                        self.assertEqual(status, expected, (flags, op, mcap, wcap, ocap))
                        if status: self.assertEqual((s.bytes(), o.bytes(), m.bytes()), (before, FILL * ocap, FILL * mcap))
                        else: self.assertEqual(s.bytes(), state_bytes(next_flags) + FILL * 15)
                        self.assertEqual(p.bytes(), raw)
                        for b in (s, p, w, o, m): b.assert_canaries()
            if count:
                state, out, m = Buffer(before), Buffer(count - 1, fill=0xa5), Buffer(16, fill=0xa5)
                self.assertEqual(self.invoke('write', *arguments(state), op, *arguments(source, work, out, m)), SMALL)
                self.assertEqual(state.bytes(), before)
                out = Buffer(count)
                self.assertEqual(self.invoke('write', *arguments(state), op, *arguments(source, work, out, m)), 0)
                self.assertEqual(state.bytes(), state_bytes(next_flags) + FILL * 15)
        for cap in range(33):
            state = Buffer(cap, fill=0xa5); result = self.invoke('init', *arguments(state))
            self.assertEqual(result, SMALL if cap < 32 else 0)
            self.assertEqual(state.bytes(), FILL * cap if cap < 32 else state_bytes())
    def test_03_invalid_state_and_utf8_have_defined_failure_order(self):
        invalid = [b'', b'\0' * 31, b'\0' * 32]
        for field, value in [(0, 0), (4, 0), (4, 2), (8, 5), (8, 6), (8, 7), (8, 0xffffffff)]:
            raw = bytearray(state_bytes()); struct.pack_into('<I', raw, field, value); invalid.append(bytes(raw))
        for at in range(12, 32):
            raw = bytearray(state_bytes()); raw[at] = 1; invalid.append(bytes(raw))
        for raw in invalid:
            s, p, w, o, m = Buffer(raw), Buffer(b'\xff'), Buffer(0), Buffer(0), Buffer(0)
            for mode in ('size', 'write'):
                tail = arguments(p, w, o, m) if mode == 'write' else arguments(p, w, m)
                self.assertEqual(self.invoke(mode, *arguments(s), 99, *tail), STATE)
            self.assertEqual(self.invoke('snapshot', *arguments(s, o)), STATE)
            self.assertEqual(s.bytes(), raw)
        malformed = [bytes([b]) for b in range(128, 256)]
        malformed += [b'\xc0\xaf', b'\xc1\xbf', b'\xe0\x80\x80', b'\xed\xa0\x80', b'\xf4\x90\x80\x80',
                      b'\xf0\x9f\x98', b'\xe2\x82', b'\xc2', b'\xff<table>', b'```\xed\xbf\xbf']
        for flags in range(5):
            for raw in malformed:
                for op in range(4):
                    s, p, w, o, m = Buffer(state_bytes(flags)), Buffer(raw), Buffer(0), Buffer(0), Buffer(0)
                    for mode in ('size', 'write'):
                        tail = arguments(p, w, o, m) if mode == 'write' else arguments(p, w, m)
                        self.assertEqual(self.invoke(mode, *arguments(s), op, *tail), BAD)
                        self.assertEqual(s.bytes(), state_bytes(flags)); self.assertEqual(p.bytes(), raw)
                    for b in (s, p, w, o, m): b.assert_canaries()
            for op, raw in [(4, b''), (0xffffffff, b''), (2, b'x'), (3, b'\0')]:
                s, p, w, o, m = Buffer(state_bytes(flags)), Buffer(raw), Buffer(len(raw), fill=0xa5), Buffer(16, fill=0xa5), Buffer(16, fill=0xa5)
                self.assertEqual(self.invoke('write', *arguments(s), op, *arguments(p, w, o, m)), BAD)
                self.assertEqual((s.bytes(), o.bytes(), m.bytes()), (state_bytes(flags), FILL * 16, FILL * 16))

    def test_04_foreign_preflight_and_read_only_overlap(self):
        s, p, w, o, m = Buffer(state_bytes()), Buffer(b'hello'), Buffer(32, fill=0xa5), Buffer(32, fill=0xa5), Buffer(16, fill=0xa5)
        contracts = [('init', arguments(s), [0], set()),
            ('snapshot', arguments(s, o), [0, 2], set()),
            ('size', arguments(s) + [0] + arguments(p, w, m), [0, 3, 5, 7], {(0, 3)}),
            ('write', arguments(s) + [0] + arguments(p, w, o, m), [0, 3, 5, 7, 9], set())]
        before = [b.bytes() for b in (s, p, w, o, m)]
        for name, args, positions, permitted in contracts:
            for at in positions:
                for pointer, extent, status in [(1, MAX + 1, 1), (0, 1, 2), ((1 << 64) - 8, 16, 3)]:
                    changed = args.copy(); changed[at:at + 2] = [C.c_void_p(pointer), extent]
                    self.assertEqual(self.invoke(name, *changed), status << 32, (name, at, status))
                    self.assertEqual([b.bytes() for b in (s, p, w, o, m)], before)
            for i, at in enumerate(positions):
                for other in positions[i + 1:]:
                    if (at, other) in permitted: continue
                    changed = args.copy(); changed[other:other + 2] = args[at:at + 2]
                    self.assertEqual(self.invoke(name, *changed), 4 << 32, (name, at, other))
                    changed[other:other + 2] = [C.c_void_p(args[at].value + 1), args[at + 1] - 1]
                    self.assertEqual(self.invoke(name, *changed), 4 << 32, (name, at, other, 'partial'))
                    self.assertEqual([b.bytes() for b in (s, p, w, o, m)], before)
        self.assertEqual(self.invoke('size', *arguments(s), 0, *arguments(s, w, m)), 0)
        self.assertEqual(struct.unpack('<4I', m.bytes()), (32, 0, 0, 1)); self.assertEqual(s.bytes(), state_bytes())
        s, m = Buffer(state_bytes(3)), Buffer(16)
        self.assertEqual(self.invoke('write', *arguments(s), 2, None, 0, None, 0, None, 0, *arguments(m)), 0)
        self.assertEqual(s.bytes(), state_bytes(4)); self.assertEqual(struct.unpack('<4I', m.bytes()), (0, 0, 4, 1))
        for b in (s, p, w, o, m): b.assert_canaries()

    def test_05_snapshot_unaligned_buffers_and_released_work(self):
        for flags in range(5):
            for cap in (0, 1, 31, 32, 47):
                s, out = Buffer(state_bytes(flags) + FILL * 9), Buffer(cap, fill=0xa5)
                expected = SMALL if cap < 32 else 0
                self.assertEqual(self.invoke('snapshot', *arguments(s, out)), expected)
                self.assertEqual(out.bytes(), FILL * cap if expected else state_bytes(flags) + FILL * (cap - 32))
                self.assertEqual(s.bytes(), state_bytes(flags) + FILL * 9)
                s.assert_canaries(); out.assert_canaries()
        for offset in range(1, 8):
            raw = '  前```private```尾😀  '.encode(); expected = '前 尾😀'.encode()
            s, p, w, o, m = [Buffer(FILL * offset + data) for data in (state_bytes() + FILL * 7, raw, FILL * len(raw), FILL * 64, FILL * 29)]
            def args(*buffers): return [x for b in buffers for x in (C.c_void_p(b.ptr.value + offset), b.size - offset)]
            self.assertEqual(self.invoke('size', *args(s), 0, *args(p, w, m)), 0)
            self.assertEqual(s.bytes(), FILL * offset + state_bytes() + FILL * 7)
            self.assertEqual(self.invoke('write', *args(s), 0, *args(p, w, o, m)), 0)
            self.assertEqual(o.bytes()[offset:offset + len(expected)], expected)
            self.assertEqual(o.bytes()[offset + len(expected):], FILL * (64 - len(expected)))
            self.assertEqual(m.bytes()[offset:offset + 16], struct.pack('<4I', len(expected), 0, 0, 1))
            for b in (s, p, w, o, m): self.assertEqual(b.bytes()[:offset], FILL * offset); b.assert_canaries()
            preserved = s.bytes(), o.bytes(), m.bytes()
            C.memset(C.c_void_p(p.ptr.value + offset), 0xdd, len(raw)); C.memset(C.c_void_p(w.ptr.value + offset), 0xee, len(raw))
            self.assertEqual((s.bytes(), o.bytes(), m.bytes()), preserved)

    def test_06_retained_original_binding_and_generation(self):
        evidence = fixture()
        for what in ('input', 'output', 'count', 'source', 'support', 'digest'):
            value = copy.deepcopy(evidence)
            if what == 'input': value['observations'][0]['input_sha256'] = '0' * 64
            elif what == 'output': value['observations'][0]['result']['outputs'][0] = 'forged'
            elif what == 'count': value['observations'][0]['result']['execution']['code_calls'] += 1
            elif what == 'source': value['receipt']['source_snapshot'][0]['sha256'] = '0' * 64
            elif what == 'support': value['receipt']['support_sha256']['markdown_blocks_cases.py'] = '0' * 64
            else: value['receipt']['execution']['observations_sha256'] = '0' * 64
            with self.assertRaises(ValueError): fixture(value)
        result = subprocess.run([sys.executable, '-B', str(HIA_ROOT / 'text/generate_markdown_blocks.py'), '--check'], capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = self.lib.hia_receipt; claims = receipt['artifacts']['shared']['claims']
        self.assertTrue(claims['direct_machine_code'])
        for name in ('fallback_used', 'c_codegen_used', 'rust_codegen_used', 'llvm_codegen_used', 'assembler_used'): self.assertFalse(claims[name])
        unresolved = receipt['artifacts']['shared']['binary_inventory']['unresolved_imports']
        self.assertFalse(set(unresolved) & {'calloc', 'malloc', 'realloc', 'free'})

    def test_07_protected_page_edges(self):
        result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), '--guard-probe'], capture_output=True, text=True, timeout=60)
        self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
        value = json.loads(result.stdout); type(self).guard = value
        self.assertEqual(value['status'], 'PASS'); self.assertGreaterEqual(value['native_calls'], 500)


def guard_probe():
    lib = load_module('text/markdown_blocks'); system = C.CDLL(None, use_errno=True); page = os.sysconf('SC_PAGE_SIZE')
    system.mmap.argtypes = [C.c_void_p, C.c_size_t, C.c_int, C.c_int, C.c_int, C.c_long]; system.mmap.restype = C.c_void_p
    system.mprotect.argtypes = [C.c_void_p, C.c_size_t, C.c_int]; system.mprotect.restype = C.c_int
    system.munmap.argtypes = [C.c_void_p, C.c_size_t]; system.munmap.restype = C.c_int
    class Guard:
        def __init__(self, raw, readonly=False):
            raw = FILL * raw if isinstance(raw, int) else raw; self.size = len(raw)
            self.middle = ((self.size + page - 1) // page) * page; self.total = self.middle + 2 * page
            self.base = system.mmap(None, self.total, 3, 0x22, -1, 0); assert self.base not in (None, (1 << 64) - 1)
            self.ptr = C.c_void_p(self.base + page + self.middle - self.size)
            assert system.mprotect(self.base, page, 0) == 0
            assert system.mprotect(self.base + page + self.middle, page, 0) == 0
            if self.size: C.memmove(self.ptr, raw, self.size)
            if readonly and self.middle: assert system.mprotect(self.base + page, self.middle, 1) == 0
        def bytes(self): return C.string_at(self.ptr, self.size)
        def close(self): assert system.munmap(self.base, self.total) == 0
    calls = 0
    samples = [b'', b'<', b'<table', b'</table', b'`', b'``', b'```', b'x```a```y',
               b'<TABLE>a</TaBlE>', b'head</table>tail', ' \u0085前😀\u3000'.encode(), b'\xff', b'\xe2\x82']
    for flags in range(5):
        for op in range(4):
            for raw in samples:
                state, src, work, meta = Guard(state_bytes(flags)), Guard(raw, True), Guard(len(raw)), Guard(16)
                status = lib.pc_markdown_blocks_size(*arguments(state), op, *arguments(src, work, meta)); calls += 1
                assert state.bytes() == state_bytes(flags) and src.bytes() == raw
                assert status in (0, BAD)
                count = struct.unpack('<4I', meta.bytes())[0] if not status else 0
                assert count <= len(raw)
                output, written = Guard(count), Guard(16)
                actual = lib.pc_markdown_blocks_write(*arguments(state), op, *arguments(src, work, output, written)); calls += 1
                assert actual == status and src.bytes() == raw
                if status:
                    assert state.bytes() == state_bytes(flags) and written.bytes() == FILL * 16
                else:
                    assert written.bytes() == meta.bytes()
                    assert state.bytes() == state_bytes(struct.unpack('<4I', meta.bytes())[2])
                snap = Guard(32)
                assert lib.pc_markdown_blocks_snapshot(*arguments(state, snap)) == 0; calls += 1
                assert snap.bytes() == state.bytes()
                for b in (state, src, work, meta, output, written, snap): b.close()
    print(json.dumps(dict(status='PASS', native_calls=calls, cases=5 * 4 * len(samples), protected_edges=True, readonly_source=True)), flush=True)

if __name__ == '__main__':
    if sys.argv[1:] == ['--guard-probe']: guard_probe()
    else: unittest.main()
