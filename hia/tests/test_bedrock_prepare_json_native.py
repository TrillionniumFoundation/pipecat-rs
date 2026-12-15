"""One-call raw JSON preparation, original bytes and complete owner controls."""
from pathlib import Path
import base64, copy, ctypes as C, gzip, hashlib, json, os, shutil, struct, subprocess, sys, tempfile, unittest
from native import Buffer, HIA_ROOT, load_module
import test_bedrock_prepare_native as prepared
import test_bedrock_body_native as body
import test_context_value_native as context_value
import test_completion_request_value_native as request_value
import test_json_forest_native as json_forest
import build_completion_request_value_oracle as request_original
import record_bedrock_prepare_json_oracle as original
from bedrock_prepare_json_cases import cases, request, exclusion, oracle_input
from bedrock_body_cases import cases as typed_cases, base, message, call, tool, wire
from completion_request_value_cases import cases as request_cases
from json_forest_cases import cases as json_cases

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
BAD, ALLOC, LIMIT, INTERNAL = 0x80001501, 0x80001503, 0x80001504, 0x80001505
SMALL, SCHEMA = 0x80001402, 0x80001203
FILL = b'\xa5'


def arguments(buffers): return [x for b in buffers for x in (b.ptr, b.size)]


def mapped(status): return {0x80000b02: ALLOC, 0x80001403: ALLOC, 0x80000b03: LIMIT, 0x80001404: LIMIT}.get(status, status)


def fixture(value=None):
    return original.validate_fixture(value if value is not None else json.loads(gzip.decompress(
        (HERE / 'data/bedrock_prepare_json_original.json.gz').read_bytes())))


class BedrockPrepareJsonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('services/bedrock_prepare_json')
        cls.parser = body.load('protocol/json_forest')
        cls.reference = prepared.BedrockPrepareTests(); cls.reference.lib = body.load('services/bedrock_prepare')
        prepared.BedrockPrepareTests.native_calls = 0
        cls.retained = fixture(); path = os.environ.get('PIPECAT_BEDROCK_BODY_ORACLE')
        cls.oracle = body.original.load(path) if path else None
        path = os.environ.get('PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE')
        cls.request_oracle = request_original.load(path) if path else None
        cls.native_calls = cls.paired = cls.parser_cases = cls.schema_cases = cls.live = cls.schema_live = cls.parser_reference_calls = 0
        cls.raw_profiles = {}; cls.allocation = None

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(raw_original_paired=cls.paired, original_json_cases=cls.parser_cases,
             raw_schema_cases=cls.schema_cases, raw_native_calls=cls.native_calls,
             fresh_original_prepare_calls=cls.live, fresh_original_schema_calls=cls.schema_live,
             qualified_prepare_reference_calls=prepared.BedrockPrepareTests.native_calls,
             qualified_json_reference_calls=cls.parser_reference_calls,
             raw_schema_profile_cases=cls.raw_profiles, allocation=cls.allocation)), flush=True)

    def raw_call(self, raw, streaming, writing, capacities=(4096, 2080, 47), expected=None):
        source = Buffer(raw); outputs = [Buffer(n, fill=0xa5) for n in capacities]
        fn = self.lib.pc_bedrock_prepare_json_write if writing else self.lib.pc_bedrock_prepare_json_size
        status = fn(source.ptr, source.size, streaming, *arguments(outputs if writing else outputs[-1:]))
        type(self).native_calls += 1
        if expected is not None: self.assertEqual(status, expected)
        if status:
            for b in outputs: self.assertEqual(b.bytes(), FILL * b.size)
        self.assertEqual(source.bytes(), raw)
        for b in [source] + outputs: b.assert_canaries()
        return status, [b.bytes() for b in outputs]

    def execute(self, raw, streaming):
        status, outputs = self.raw_call(raw, streaming, False)
        if status:
            self.raw_call(raw, streaming, True, (0, 0, 0), status)
            return status, None
        version, nb, mb, noop, mode, r0, r1, r2 = struct.unpack('<8I', outputs[2][:32])
        self.assertEqual((version, mode, r0, r1, r2), (1, streaming, 0, 0, 0)); self.assertIn(noop, (0, 1))
        self.assertLessEqual(nb, MAX); self.assertLessEqual(mb, 2048)
        self.assertEqual(outputs[2][32:], FILL * 15)
        capacities = (min(MAX, nb + 19), mb + 17, 47)
        _, written = self.raw_call(raw, streaming, True, capacities, 0)
        self.assertEqual(written[2], outputs[2]); self.assertEqual(written[0][nb:], FILL * (capacities[0] - nb))
        self.assertEqual(written[1][mb:], FILL * 17)
        return 0, dict(ok=True, model=written[1][:mb].decode(), body_json=written[0][:nb].decode(), noop_tool=bool(noop))

    def parse_reference(self, raw):
        source, meta = Buffer(raw), Buffer(16)
        status = self.parser.pc_json_forest_size(source.ptr, source.size, meta.ptr, meta.size)
        type(self).parser_reference_calls += 1
        if status: return mapped(status), None
        _, nb, pb, _ = struct.unpack('<4I', meta.bytes()); n, p = Buffer(nb), Buffer(pb)
        self.assertEqual(self.parser.pc_json_forest_parse(source.ptr, source.size, n.ptr, n.size,
                         p.ptr, p.size, meta.ptr, meta.size), 0); type(self).parser_reference_calls += 1
        self.assertEqual(source.bytes(), raw)
        for b in (source, meta, n, p): b.assert_canaries()
        return 0, (n.bytes(), p.bytes(), 0)

    def test_01_actual_original_prepare_raw_documents(self):
        earlier = {label: row['result'] for (label, _), row in zip(typed_cases(), body.fixture()['observations'], strict=True)}
        excluded = {}
        for label, case in typed_cases():
            reason = exclusion(case)
            if reason: excluded.setdefault(reason, []).append(label)
        self.assertEqual({k: len(v) for k, v in excluded.items()}, {'opaque-byte-array-profile': 2, 'post-serde-nonfinite-bits': 18})
        for (label, raw, streaming), row in zip(cases(), self.retained['observations'], strict=True):
            with self.subTest(label=label):
                status, actual = self.execute(raw, streaming)
                if status: actual = dict(ok=False, error=prepared.error(status))
                self.assertEqual(actual, prepared.result_view(row['result']))
                if label.startswith('original/'):
                    self.assertEqual(row['result'], earlier[label.removeprefix('original/')])
                if self.oracle:
                    self.assertEqual(body.original.observe(self.oracle, oracle_input(raw, streaming)), row['result'])
                    type(self).live += 2
                type(self).paired += 1
        self.assertEqual(type(self).paired, 3018)

    def test_02_original_parser_observations_before_request_policy(self):
        evidence = json_forest.fixture()
        for (label, raw, exact), row in zip(json_cases(), evidence['observations'], strict=True):
            with self.subTest(label=label):
                status, observed = self.execute(raw, 1)
                if row['status']:
                    if not exact and row['status'] in json_forest.ADMISSION: self.assertIn(status, json_forest.ADMISSION)
                    else: self.assertEqual(status, mapped(row['status']))
                else:
                    nodes, pool = [base64.b64decode(row[key], validate=True) for key in ['nodes', 'strings']]
                    wanted, actual = self.reference.execute((nodes, pool, 0), 1)
                    self.assertEqual((status, observed), (mapped(wanted), actual))
                type(self).parser_cases += 1
        self.assertEqual(type(self).parser_cases, 1751)

    def test_03_schema_raw_variants_and_qualified_value_entry(self):
        values = request_cases() + list(request_value.directed_cases())
        self.assertEqual(len(values), 4243)
        for label, value in values:
            with self.subTest(label=label):
                raw = wire(value); status, actual = self.execute(raw, 1)
                if len(raw) > MAX:
                    self.assertEqual(status, 1 << 32); type(self).raw_profiles['source_extent'] = type(self).raw_profiles.get('source_extent', 0) + 1
                else:
                    parse_status, buffers = self.parse_reference(raw)
                    if parse_status:
                        self.assertEqual(status, parse_status); type(self).raw_profiles['forest_profile'] = type(self).raw_profiles.get('forest_profile', 0) + 1
                    else:
                        wanted, observed = self.reference.execute(buffers, 1)
                        self.assertEqual((status, actual), (mapped(wanted), observed))
                        if self.request_oracle:
                            result = request_original.observe(self.request_oracle, *buffers)
                            self.assertEqual(status == SCHEMA, result['schema_status'] != 0)
                            type(self).schema_live += 1 + (result['schema_status'] == 0)
                type(self).schema_cases += 1
        self.assertEqual(type(self).schema_cases, 4243)

    def test_04_capacity_error_precedence_and_explicit_profiles(self):
        raw = request(base()); _, outputs = self.raw_call(raw, 1, False, expected=0)
        meta = struct.unpack('<8I', outputs[2][:32]); limits = [meta[1], meta[2], 32]
        for index, limit in enumerate(limits):
            for capacity in (range(limit) if index else sorted({0, 1, limit // 2, limit - 1})):
                caps = limits.copy(); caps[index] = capacity
                self.raw_call(raw, 1, True, tuple(caps), SMALL)
        for cap in range(32): self.raw_call(raw, 1, False, (0, 0, cap), SMALL)
        self.raw_call(raw, 1, True, tuple(limits), 0)
        over_tokens = b'[' + b','.join([b'0'] * 32768) + b']'
        invalid = [(b'', 0x80000001), (b'{"a":0,}', 0x80000001), (b'1e9999', 0x80000004),
                   (b'[' * 128 + b'0' + b']' * 128, 0x80000003),
                   (b'{"a":1e9999,"a":0}', 0x80000004), (over_tokens, LIMIT),
                   (over_tokens + b'x', 0x80000001),
                   (b'[' + b','.join([b'null'] * 21845) + b']', LIMIT),
                   (b'{"model":"m","context":null}', SCHEMA),
                   (b'{"model":"..","context":{"messages":[{"role":"tool"}]},"max_tokens":0}', 0x8000121c),
                   (b'{"model":"..","context":{},"max_tokens":0}', 0x80001231),
                   (b'{"model":"m","context":{},"max_tokens":0,"temperature":2}', 0x80001232)]
        for source, wanted in invalid:
            for writing in (False, True): self.raw_call(source, 1, writing, (0, 0, 0), wanted)
        for streaming in (2, 0x7fffffff, 0xffffffff):
            for source in (raw, b'1e9999'):
                for writing in (False, True): self.raw_call(source, streaming, writing, (0, 0, 0), BAD)
        self.assertEqual(self.execute(b' ' * (MAX - len(raw)) + raw, 1)[0], 0)
        self.raw_call(b' ' * (MAX - len(raw) + 1) + raw, 1, True, expected=1 << 32)
        value = dict(model='m', context={'messages': [message('user', 'x')]})
        _, normal = self.execute(wire(value), 1); overhead = len(normal['body_json'].encode()) - 1
        for size in (MAX, MAX + 1):
            count, remainder = divmod(size - overhead, 6); text = '\x00' * count + 'x' * remainder
            current = copy.deepcopy(value); current['context']['messages'][0]['content'] = text; source = wire(current)
            self.assertLessEqual(len(source), MAX)
            expected = normal['body_json'].replace('"text":"x"', '"text":' + json.dumps(text, separators=(',', ':')))
            self.assertEqual(len(expected.encode()), size)
            if size == MAX:
                code, actual = self.execute(source, 1); self.assertEqual(code, 0); self.assertEqual(actual['body_json'], expected)
            else:
                for writing in (False, True): self.raw_call(source, 1, writing, (0, 0, 0), LIMIT)
            if self.oracle:
                self.assertEqual(body.original.observe(self.oracle, oracle_input(source, 1))['body_json'], expected); type(self).live += 2

    def test_05_unaligned_foreign_guards_and_no_retained_input(self):
        raw = request(base()); _, reference = self.raw_call(raw, 1, True, expected=0); sizes = [4096, 2080, 47]
        for offset in range(1, 8):
            source = Buffer(FILL * offset + raw); outputs = [Buffer(FILL * offset + FILL * n) for n in sizes]
            args = [C.c_void_p(source.ptr.value + offset), len(raw), 1]
            for b, n in zip(outputs, sizes): args += [C.c_void_p(b.ptr.value + offset), n]
            self.assertEqual(self.lib.pc_bedrock_prepare_json_write(*args), 0); type(self).native_calls += 1
            self.assertEqual(source.bytes(), FILL * offset + raw)
            for b, expected in zip(outputs, reference): self.assertEqual(b.bytes(), FILL * offset + expected); b.assert_canaries()
            source.assert_canaries()
        for writing in (False, True):
            source = Buffer(raw); outputs = [Buffer(n, fill=0xa5) for n in sizes]
            args = [source.ptr, source.size, 1] + arguments(outputs if writing else outputs[-1:])
            fn = self.lib.pc_bedrock_prepare_json_write if writing else self.lib.pc_bedrock_prepare_json_size
            positions = [0, 3, 5, 7] if writing else [0, 3]
            for at in positions:
                for pointer, extent, wanted in [(1, MAX + 1, 1), (0, 1, 2), ((1 << 64) - 8, 16, 3)]:
                    changed = args.copy(); changed[at:at + 2] = [C.c_void_p(pointer), extent]
                    self.assertEqual(fn(*changed), wanted << 32); type(self).native_calls += 1
            for left in range(len(positions)):
                for right in range(left + 1, len(positions)):
                    changed = args.copy(); changed[positions[right]:positions[right] + 2] = args[positions[left]:positions[left] + 2]
                    self.assertEqual(fn(*changed), 4 << 32); type(self).native_calls += 1
            for b in outputs: self.assertEqual(b.bytes(), FILL * b.size); b.assert_canaries()
        source = Buffer(raw); outputs = [Buffer(n, fill=0xa5) for n in sizes]
        self.assertEqual(self.lib.pc_bedrock_prepare_json_write(source.ptr, source.size, 1, *arguments(outputs)), 0); type(self).native_calls += 1
        snapshots = [b.bytes() for b in outputs]; C.memset(source.ptr, 0xdd, source.size)
        self.assertEqual([b.bytes() for b in outputs], snapshots)

    def test_06_checked_core_base_identity_and_fail_closed_inputs(self):
        sys.path.insert(0, str(HIA_ROOT / 'services')); import generate_bedrock_prepare_json as generator
        material, inputs = generator.input_material(); plan = json.loads(material)
        receipt = self.lib.hia_receipt; composition = receipt['composition']
        self.assertEqual((composition['final_function_count'], composition['final_core_nodes'],
                          composition['final_core_bytes']), (220, 261555, 2444083))
        self.assertEqual(composition['material_sha256'], hashlib.sha256(material).hexdigest())
        self.assertEqual(receipt['inputs'], inputs); self.assertEqual(len(inputs), 28)
        self.assertEqual(composition['function_inventory'], plan['function_inventory'])
        self.assertEqual(composition['selected_functions'], plan['selected_functions'])
        self.assertEqual(composition['driver_constant_audit'], [])
        self.assertEqual(composition['base_core_sha256'], self.reference.lib.hia_receipt['core_sha256'])
        base_core = json.loads(self.reference.lib.hia_artifact.with_suffix('.core.json').read_bytes())
        core = json.loads(self.lib.hia_artifact.with_suffix('.core.json').read_bytes())
        actual = {fn['name']: fn for fn in core['functions']}
        for fn in base_core['functions']: self.assertEqual(actual[fn['name']], fn)
        self.assertEqual(set(actual) - {fn['name'] for fn in base_core['functions']},
                         {'_bpj_run', 'pc_bedrock_prepare_json_size', 'pc_bedrock_prepare_json_write'})
        for key in ['base_definitions_unchanged', 'every_patch_whole_core_verified',
                    'final_whole_core_verified', 'original_and_transformed_driver_whole_core_verified',
                    'private_parser_grants_no_admission', 'compiler_limits_unchanged']:
            self.assertTrue(composition[key])
        for key in ['native_module_graph_used', 'production_runtime_host_calls']: self.assertFalse(composition[key])
        for patch in composition['patches']:
            self.assertLessEqual(patch['edits'], 64); self.assertTrue(patch['claims']['whole_module_rechecked'])
        with tempfile.TemporaryDirectory(prefix='prepare-json-plan-') as directory:
            target = Path(directory); paths = set()
            for record in inputs:
                if 'module' in record: paths.update([record['module'] + '.hia', record['module'] + '.abi.json'])
                else: paths.add(record['path'])
            for relative in paths:
                path = target / relative; path.parent.mkdir(parents=True, exist_ok=True); shutil.copyfile(HIA_ROOT / relative, path)
            self.assertEqual(generator.input_material(target), (material, inputs))
            for relative in ['services/generate_bedrock_prepare_json.py', 'services/bedrock_prepare_constants.py',
                             'services/bedrock_prepare.inputs.json', 'services/bedrock_prepare.hia']:
                path = target / relative; raw = path.read_bytes(); path.write_bytes(raw + b'\n')
                with self.assertRaises(ValueError): generator.input_material(target)
                path.write_bytes(raw)
            path = target / 'services/bedrock_prepare_json.inputs.json'; changed = copy.deepcopy(plan)
            changed['base_composition']['inputs'].pop(); path.write_bytes(generator.wire(changed))
            with self.assertRaises(ValueError): generator.input_material(target)
            path.write_bytes(material)
            path = target / 'services/bedrock_prepare_json.hia'; raw = path.read_bytes()
            path.write_bytes(raw.replace(b'"function":"_bp_run"', b'"function":"missing"', 1))
            with self.assertRaises(ValueError): generator.input_material(target)
            path.write_bytes(raw); path.unlink(); path.symlink_to(HIA_ROOT / 'services/bedrock_prepare_json.hia')
            with self.assertRaises(ValueError): generator.input_material(target)
        result = subprocess.run([sys.executable, '-B', str(HIA_ROOT / 'services/generate_bedrock_prepare_json.py'), '--check'],
                                capture_output=True, text=True, timeout=30)
        self.assertEqual(result.returncode, 0, result.stderr)
        claims = receipt['artifacts']['shared']['claims']; self.assertTrue(claims['direct_machine_code'])
        for key in ['fallback_used', 'c_codegen_used', 'rust_codegen_used', 'llvm_codegen_used', 'assembler_used']:
            self.assertFalse(claims[key])

    def test_07_retained_original_input_and_observation_binding(self):
        selected = next(i for i, row in enumerate(self.retained['observations']) if row['result']['ok'])
        for change in ['result', 'source', 'support', 'library', 'execution']:
            value = copy.deepcopy(self.retained)
            if change == 'result': value['observations'][selected]['result']['noop_tool'] = not value['observations'][selected]['result']['noop_tool']
            elif change == 'source': value['observations'][selected]['input_sha256'] = '0' * 64
            elif change == 'support': value['support_sha256']['bedrock_prepare_json_cases.py'] = '0' * 64
            elif change == 'library': value['library_sha256'] = '0' * 64
            else: value['execution']['observations_sha256'] = '0' * 64
            with self.assertRaises(ValueError): fixture(value)

    def test_08_every_nested_allocation_failure_erases_private_owners(self):
        compiler = shutil.which('cc') or shutil.which('gcc'); self.assertIsNotNone(compiler)
        with tempfile.TemporaryDirectory(prefix='prepare-json-alloc-') as directory:
            source, library = Path(directory) / 'alloc.c', Path(directory) / 'alloc.so'; source.write_text(ALLOCATOR_C)
            subprocess.run([compiler, '-shared', '-fPIC', '-O2', '-Wall', '-Wextra', '-Werror', str(source), '-o', str(library)],
                           capture_output=True, text=True, check=True)
            env = dict(os.environ, LD_PRELOAD=str(library), PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
            result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), '--allocation-probe'],
                                    env=env, capture_output=True, text=True, timeout=180)
            self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
            value = json.loads(result.stdout); type(self).allocation = value
            self.assertEqual(value['status'], 'PASS'); self.assertGreater(value['fault_cases'], 5000)
            self.assertGreater(value['maximum_live'], 18)


ALLOCATOR_C = context_value.allocator_source() + r'''
typedef uint64_t (*JSZ)(void*,uint64_t,uint32_t,void*,uint64_t);
typedef uint64_t (*JWR)(void*,uint64_t,uint32_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t prepare_json_fault(void *fn,const uint64_t *a,uint64_t writing,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;uint64_t result;
 if(writing)result=((JWR)fn)((void*)(uintptr_t)a[0],a[1],(uint32_t)a[2],(void*)(uintptr_t)a[3],a[4],(void*)(uintptr_t)a[5],a[6],(void*)(uintptr_t)a[7],a[8]);
 else result=((JSZ)fn)((void*)(uintptr_t)a[0],a[1],(uint32_t)a[2],(void*)(uintptr_t)a[7],a[8]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''


def allocation_probe():
    lib = load_module('services/bedrock_prepare_json'); fault = C.CDLL(None).prepare_json_fault
    fault.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64, C.c_uint64, C.POINTER(C.c_uint64)]; fault.restype = C.c_uint64
    values = [None, {}, True, dict(model='m', context=None), dict(model='m', context={}),
              dict(model='m', context={'messages': [message()]}),
              dict(model='m', context={'messages': [message('assistant', [dict(type='bedrock_redacted', data=[0, 255])])]}),
              dict(model='m', context={'messages': [{'role': 'tool'}]}), dict(model='..', context={}),
              dict(model='m', context={}, max_tokens=0), dict(model='m', context={}, temperature=2.0),
              dict(model='m', context={}, extra={'unknown': True}),
              dict(model='m', context={'messages': [message('assistant', None, tool_calls=[call()]),
                   message('tool', '{"a":1,"a":2}', tool_call_id='call-1')], 'tools': [tool()]}),
              dict(model='m', context={'messages': [message('assistant', [dict(type='bedrock_reasoning', text='secret', signature='sig')])]}, system_instruction='private')]
    samples = [wire(value) for value in values]; chosen = set()
    for (label, case), row in zip(typed_cases(), body.fixture()['observations'], strict=True):
        observed = row['result']
        if not observed['ok'] and observed['error'] in body.ADAPTER_ERRORS.values() and observed['error'] not in chosen and not exclusion(case):
            samples.append(request(case)); chosen.add(observed['error'])
    samples += [b'', b'1e9999', b'[' * 128 + b'0' + b']' * 128,
                b'[' + b','.join([b'0'] * 32768) + b']', b'[' + b','.join([b'null'] * 21845) + b']',
                b'{"model":"..","model":"m","context":{"messages":[{"role":"user","content":"secret"}]}}']
    minimal = dict(model='m', context={'messages': [message('user', 'x')]}); raw, meta = Buffer(wire(minimal)), Buffer(32)
    assert lib.pc_bedrock_prepare_json_size(raw.ptr, raw.size, 1, meta.ptr, meta.size) == 0
    overhead = struct.unpack('<8I', meta.bytes())[1] - 1
    count, remainder = divmod(MAX + 1 - overhead, 6)
    minimal['context']['messages'][0]['content'] = '\x00' * count + 'x' * remainder
    samples.append(wire(minimal)); assert len(samples[-1]) <= MAX
    paths = faults = peak = 0
    for raw in samples:
        for streaming in (0, 1):
            for writing in (False, True):
                for small in (False, True):
                    source = Buffer(raw); outputs = [Buffer(4096, fill=0xa5), Buffer(2048, fill=0xa5), Buffer(0 if small else 32, fill=0xa5)]
                    args = (C.c_uint64 * 9)(source.ptr.value, source.size, streaming,
                           *[x for b in outputs for x in (b.ptr.value, b.size)])
                    stats = (C.c_uint64 * 6)(); before = [b.bytes() for b in outputs]
                    fn = C.cast(lib.pc_bedrock_prepare_json_write if writing else lib.pc_bedrock_prepare_json_size, C.c_void_p)
                    status = fault(fn, args, int(writing), 0, stats); requests = stats[0]; paths += 1; peak = max(peak, stats[5])
                    assert stats[1] == stats[2] and stats[3] == stats[4] == 0, (streaming, writing, hex(status), list(stats))
                    if status: assert [b.bytes() for b in outputs] == before
                    for failure in range(1, requests + 1):
                        for b in outputs: C.memset(b.ptr, 0xa5, b.size)
                        status = fault(fn, args, int(writing), failure, stats); faults += 1
                        assert status == ALLOC, (streaming, writing, failure, hex(status), list(stats))
                        assert [b.bytes() for b in outputs] == before
                        assert stats[1] == stats[2] and stats[3] == stats[4] == 0, (streaming, writing, failure, list(stats))
                        assert source.bytes() == raw
                        for b in [source] + outputs: b.assert_canaries()
    print(json.dumps(dict(status='PASS', paths=paths, fault_cases=faults, maximum_live=peak,
                         live_owners=0, dirty_frees=0, adapter_error_classes=len(chosen))), flush=True)


if __name__ == '__main__':
    if len(sys.argv) == 2 and sys.argv[1] == '--allocation-probe': allocation_probe()
    else: unittest.main()
