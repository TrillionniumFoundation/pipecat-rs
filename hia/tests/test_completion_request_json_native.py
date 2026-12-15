"""Retain real JSON Value -> CompletionRequest evidence and qualify publication."""
from __future__ import annotations
import base64, copy, ctypes as C, gzip, hashlib, importlib.util, json, os
import shutil, struct, subprocess, sys, tempfile, unittest
from pathlib import Path
from native import Buffer, HIA_ROOT, load_module
from json_forest_cases import cases as json_cases
from completion_request_value_cases import cases as request_cases, defaults, request
from test_completion_request_value_native import directed_cases, fields_witness
from test_context_value_native import witness as context_witness, allocator_source
import build_json_forest_oracle as json_original
import build_completion_request_value_oracle as request_original

HERE = Path(__file__).resolve().parent
MAX, FILL = 1 << 20, 0xa5
ALLOC, SMALL = 0x80001101, 0x80001102
FOREST_ALLOC, REQUEST_ALLOC, SCHEMA, FOREST_LIMIT = 0x80000b02, 0x80000e05, 0x80000e03, 0x80000b03
ADMISSION = {0x80000001, 0x80000003, 0x80000004}
DATA = HERE / 'data/completion_request_json_original.json.gz'
FIXTURE_SCHEMA = 'pipecat.hia.completion-request-json-fixture.v1'
SUPPORT = ['json_forest_cases.py', 'completion_request_value_cases.py',
           'test_completion_request_value_native.py', 'test_context_value_native.py', 'native.py']

def raw_json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False, separators=(',', ':')).encode()

def directed():
    settings = raw_json(defaults())
    rows = [
        ('minimum', b'{"model":"m","context":{}}'),
        ('duplicate-model-valid', b'{"model":false,"model":"m","context":{}}'),
        ('duplicate-model-invalid', b'{"model":"m","model":false,"context":{}}'),
        ('escaped-key-overrides', b'{"model":false,"\\u006dodel":"m","context":{}}'),
        ('duplicate-context-valid', b'{"model":"m","context":null,"context":{}}'),
        ('duplicate-context-invalid', b'{"model":"m","context":{},"context":null}'),
        ('duplicate-settings-valid', b'{"model":"m","context":{},"settings":{},"settings":' + settings + b'}'),
        ('duplicate-settings-invalid', b'{"model":"m","context":{},"settings":' + settings + b',"settings":{}}'),
        ('duplicate-extra-last-object', b'{"model":"m","context":{},"extra":false,"extra":{"a":1}}'),
        ('duplicate-extra-last-scalar', b'{"model":"m","context":{},"extra":{},"extra":false}'),
        ('overwritten-overflow', b'{"model":1e9999,"model":"m","context":{}}'),
        ('overwritten-surrogate', b'{"model":"\\ud800","model":"m","context":{}}'),
        ('unknown-overflow', b'{"model":"m","context":{},"unknown":{"a":1e9999}}'),
        ('unknown-invalid-utf8', b'{"model":"m","context":{},"unknown":"\xff"}'),
        ('negative-zero-temperature', b'{"model":"m","context":{},"temperature":-0}'),
        ('negative-zero-integer', b'{"model":"m","context":{},"max_tokens":-0}'),
        ('unsigned-limit-extra', b'{"model":"m","context":{},"extra":{"u":18446744073709551615,"i":-9223372036854775808,"f":-0}}'),
        ('unsigned-overflow-extra', b'{"model":"m","context":{},"extra":{"u":18446744073709551616}}'),
        ('request-sequence', b'[' + settings + b',"m",{},null,-0,17,{}]'),
        ('schema-before-policy', b'{"model":"","context":{"messages":[{"role":"tool"}]},"temperature":3,"max_tokens":0}'),
        ('nested-duplicate-role', b'{"model":"m","context":{"messages":[{"role":"assistant","role":"user","content":[{"type":"thinking","text":"x","signature":null}]}]}}'),
        ('nested-duplicate-content', b'{"model":"m","context":{"messages":[{"role":"user","content":[{"type":"input_audio","type":"text","text":"hello"}]}]}}'),
        ('redacted-bytes', b'{"model":"m","context":{"messages":[{"role":"assistant","content":[{"type":"bedrock_redacted","data":[0,255,128]}]}]}}'),
        ('duplicate-redacted-invalid', b'{"model":"m","context":{"messages":[{"role":"assistant","content":[{"type":"bedrock_redacted","data":[0,255],"data":[0.0]}]}]}}'),
        ('unicode-null', b'{"model":"m\\u0000\\u00e9\\ud83d\\ude00","context":{},"system_instruction":"\\u0000"}'),
    ]
    minimum = rows[0][1]
    rows.append(('whitespace-boundary', b' ' * (MAX - len(minimum)) + minimum))
    for label, prefix, suffix in [
        ('model-boundary', b'{"context":{},"model":"', b'"}'),
        ('unknown-boundary', b'{"context":{},"model":"m","unknown":"', b'"}'),
        ('content-boundary', b'{"model":"m","context":{"messages":[{"role":"user","content":"', b'"}]}}'),
    ]:
        rows.append((label, prefix + b'x' * (MAX - len(prefix) - len(suffix)) + suffix))
    for depth in (125, 126, 127, 128):
        rows.append(('depth-' + str(depth), b'{"model":"m","context":{},"unknown":' + b'[' * depth + b'0' + b']' * depth + b'}'))
    rows.append(('forest-capacity', b'{"model":"m","context":{},"unknown":[' + b','.join([b'null'] * (MAX // 48)) + b']}'))
    for spelling in (b'0', b'-0', b'0.0', b'-0.0', b'5e-324', b'-5e-324', b'1.7976931348623157e308',
                     b'9007199254740993', b'18446744073709551615', b'-9223372036854775808', b'1e9999'):
        rows.append(('number/' + spelling.decode(), b'{"model":"m","context":{},"temperature":' + spelling + b'}'))
    return rows

def cases():
    rows = [('json/' + label, raw, exact) for label, raw, exact in json_cases()]
    for group, values in (('request', request_cases()), ('request-directed', directed_cases())):
        for label, value in values:
            raw = raw_json(value)
            if len(raw) > MAX: raise ValueError('unexpected original request corpus extent')
            rows.append((group + '/' + label, raw, True))
    rows.extend(('raw/' + label, raw, True) for label, raw in directed())
    if len({label for label, _, _ in rows}) != len(rows): raise ValueError('duplicate raw request label')
    if any(len(raw) > MAX for _, raw, _ in rows): raise ValueError('raw corpus exceeds foreign input profile')
    return rows

def support():
    return {name: json_original.digest(HERE / name) for name in SUPPORT}

def input_digest(rows):
    digest = hashlib.sha256()
    for label, raw, exact in rows:
        digest.update(label.encode() + b'\0' + bytes([exact])); digest.update(len(raw).to_bytes(8, 'little')); digest.update(raw)
    return digest.hexdigest()

def observation_digest(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(',', ':')).encode()).hexdigest()

def execution(rows):
    parsed = sum(row['stage'] != 'parser' for row in rows); valid = sum(row['stage'] == 'valid' for row in rows)
    return dict(cases=len(rows), parsed_values=parsed, schema_success=valid,
                original_parser_calls=len(rows) + parsed, original_conversion_calls=parsed + valid,
                observations_sha256=observation_digest(rows))

def original_libraries():
    paths = [os.environ.get('PIPECAT_JSON_FOREST_ORACLE'), os.environ.get('PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE')]
    if any(paths) and not all(paths): raise RuntimeError('fresh raw Request comparison requires both source-bound original libraries')
    return (json_original.load(paths[0]), request_original.load(paths[1])) if all(paths) else None

def observe(libraries, raw):
    parser, request_library = libraries; source, metadata = Buffer(raw), Buffer(16, fill=FILL)
    status = parser.oracle_json_forest(source.ptr, source.size, None, 0, None, 0, metadata.ptr, metadata.size, 0)
    empty = dict(nodes=None, strings=None, parser_metadata=None, witness=None)
    if status:
        if status not in ADMISSION | {FOREST_LIMIT}: raise ValueError('unexpected original parser refusal: ' + hex(status))
        if metadata.bytes() != bytes([FILL]) * 16 or source.bytes() != raw: raise ValueError('original parser failure changed caller bytes')
        source.assert_canaries(); metadata.assert_canaries()
        return dict(status=status, stage='parser', **empty)
    count, node_bytes, pool_bytes, tokens = struct.unpack('<4I', metadata.bytes())
    if not 0 < count <= MAX // 48 or node_bytes != count * 48 or pool_bytes > MAX or not 0 < tokens <= MAX // 32:
        raise ValueError('invalid original forest extents')
    nodes, pool = Buffer(node_bytes), Buffer(pool_bytes); before = metadata.bytes()
    status = parser.oracle_json_forest(source.ptr, source.size, nodes.ptr, nodes.size, pool.ptr, pool.size, metadata.ptr, metadata.size, 1)
    if status or metadata.bytes() != before or source.bytes() != raw: raise ValueError('original forest publication changed measured result')
    for buffer in (source, metadata, nodes, pool): buffer.assert_canaries()
    result = request_original.observe(request_library, nodes.bytes(), pool.bytes(), 0)
    if result['schema_status']: return dict(status=result['schema_status'], stage='schema', **empty)
    enc = lambda data: base64.b64encode(data).decode()
    return dict(status=0, stage='valid', nodes=enc(nodes.bytes()), strings=enc(pool.bytes()),
                parser_metadata=enc(metadata.bytes()), witness=result['witness'])

def validate_fixture(value):
    if value['schema'] != FIXTURE_SCHEMA: raise ValueError('unknown original raw Request fixture')
    receipt = value['receipt']
    if receipt['recorder_sha256'] != json_original.digest(__file__) or receipt['support_sha256'] != support() or receipt['production_dependency'] is not False:
        raise ValueError('raw Request recorder identity changed')
    json_original.validate_receipt(receipt['json_original']); request_original.validate_receipt(receipt['request_original'])
    if receipt['original_receipts_sha256'] != observation_digest([receipt['json_original'], receipt['request_original']]):
        raise ValueError('raw Request original receipt changed')
    rows, observed = cases(), value['observations']
    if value['cases_sha256'] != input_digest(rows) or len(rows) != len(observed): raise ValueError('raw Request corpus changed')
    allowed = {'parser': ADMISSION | {FOREST_LIMIT}, 'schema': {SCHEMA}, 'valid': {0}}
    for (label, raw, exact), row in zip(rows, observed, strict=True):
        if (row['label'], row['source_sha256'], row['exact_error_class']) != (label, hashlib.sha256(raw).hexdigest(), exact):
            raise ValueError('raw Request input identity changed')
        if row['status'] not in allowed.get(row['stage'], set()): raise ValueError('unexpected original raw Request result')
        if row['status']:
            if any(row[key] is not None for key in ('nodes', 'strings', 'parser_metadata', 'witness')):
                raise ValueError('failed original request cannot publish a witness')
        else:
            nodes, pool, meta = [base64.b64decode(row[key], validate=True) for key in ('nodes', 'strings', 'parser_metadata')]
            count, nbytes, pbytes, tokens = struct.unpack('<4I', meta)
            if nbytes != len(nodes) or pbytes != len(pool) or count * 48 != nbytes or not 0 < count <= MAX // 48 or not 0 < tokens <= MAX // 32:
                raise ValueError('original raw Request output extent changed')
            if row['witness'] is None: raise ValueError('successful original request lacks typed witness')
    if receipt['execution'] != execution(observed): raise ValueError('raw Request observations differ from execution receipt')
    return value

def fixture():
    return validate_fixture(json.loads(gzip.decompress(DATA.read_bytes())))

def record(path):
    libraries = original_libraries()
    if libraries is None: raise RuntimeError('recording needs both authenticated original shared libraries')
    recorder_hash, helpers, rows = json_original.digest(__file__), support(), cases()
    observed = [dict(label=label, source_sha256=hashlib.sha256(raw).hexdigest(), exact_error_class=exact,
                     **observe(libraries, raw)) for label, raw, exact in rows]
    if json_original.digest(__file__) != recorder_hash or support() != helpers: raise ValueError('recorder changed during original execution')
    for library, original in zip(libraries, (json_original, request_original)):
        original.validate_receipt(library.receipt)
        if original.digest(library._name) != library.receipt['artifact_sha256']: raise ValueError('original library changed during recording')
    receipt = dict(recorder_sha256=recorder_hash, support_sha256=helpers, production_dependency=False,
                   json_original=libraries[0].receipt, request_original=libraries[1].receipt,
                   original_receipts_sha256=observation_digest([library.receipt for library in libraries]), execution=execution(observed))
    value = dict(schema=FIXTURE_SCHEMA, receipt=receipt, cases_sha256=input_digest(rows), observations=observed)
    validate_fixture(value); path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress((json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode(), mtime=0))
    print(json.dumps(dict(status='PASS', fixture=str(path), fixture_sha256=json_original.digest(path), **receipt['execution'])), flush=True)

class CompletionRequestJsonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('services/completion_request_json')
        cls.request_lib = load_module('services/completion_request_value')
        cls.context = load_module('services/context_value'); cls.settings = load_module('services/bedrock_settings')
        cls.fixture, cls.originals = fixture(), original_libraries()
        cls.native_calls = cls.retained = cls.live_parser = cls.live_conversion = 0; cls.allocation = None

    @classmethod
    def tearDownClass(cls):
        load_module('services/completion_request_json')
        print(json.dumps(dict(completion_request_json_retained=cls.retained, native_calls=cls.native_calls,
                             live_original_parser_calls=cls.live_parser, live_original_conversion_calls=cls.live_conversion,
                             allocation=cls.allocation)), flush=True)

    def consume(self, nodes, pool, fields, metadata):
        version, count, nbytes, pbytes, root, dbytes, qbytes, fbytes = struct.unpack('<8I', metadata)
        self.assertEqual((version, count * 48, nbytes, pbytes, fbytes), (1, nbytes, len(nodes), len(pool), 128))
        self.assertLess(root, count); self.assertLessEqual(dbytes, MAX); self.assertLessEqual(qbytes, MAX)
        n, p, f, m = Buffer(nodes), Buffer(pool), Buffer(151, fill=FILL), Buffer(39, fill=FILL)
        status = self.request_lib.pc_completion_request_value_extract(n.ptr, n.size, p.ptr, p.size, 0, f.ptr, f.size, m.ptr, m.size)
        type(self).native_calls += 1; self.assertEqual(status, 0)
        self.assertEqual(f.bytes(), fields + bytes([FILL]) * 23)
        self.assertEqual(m.bytes(), struct.pack('<4I', 1, root, dbytes, qbytes) + bytes([FILL]) * 23)
        d, q, cm = Buffer(dbytes), Buffer(qbytes), Buffer(32)
        status = self.context.pc_context_value_extract(n.ptr, n.size, p.ptr, p.size, root, d.ptr, d.size, q.ptr, q.size, cm.ptr, cm.size)
        type(self).native_calls += 1; self.assertEqual(status, 0)
        sizes = struct.unpack('<8I', cm.bytes()); self.assertEqual(sizes[:2], (dbytes, qbytes)); self.assertEqual(sizes[6], root)
        actual = fields_witness(fields, nodes, pool, context_witness(d.bytes(), q.bytes(), nodes, pool))
        self.assertEqual((n.bytes(), p.bytes()), (nodes, pool))
        for buffer in (n, p, f, m, d, q, cm): buffer.assert_canaries()
        return actual

    def execute(self, raw, *, capacities=None, expected=None, destroy_source=False):
        source, measured = Buffer(raw), Buffer(55, fill=FILL)
        measured_status = self.lib.pc_completion_request_json_size(source.ptr, source.size, measured.ptr, measured.size)
        type(self).native_calls += 1
        self.assertEqual(source.bytes(), raw)
        if measured_status:
            self.assertEqual(measured.bytes(), bytes([FILL]) * measured.size)
            default_capacities = (17, 17, 17, 17)
        else:
            self.assertEqual(measured.bytes()[32:], bytes([FILL]) * 23)
            sizes = struct.unpack('<8I', measured.bytes()[:32])
            self.assertEqual((sizes[0], sizes[7]), (1, 128))
            default_capacities = (min(MAX, sizes[2] + 13), min(MAX, sizes[3] + 17), 151, 55)
        outputs = [Buffer(size, fill=FILL) for size in (default_capacities if capacities is None else capacities)]
        nodes, pool, fields, metadata = outputs
        args = [source.ptr, source.size, nodes.ptr, nodes.size, pool.ptr, pool.size, fields.ptr, fields.size, metadata.ptr, metadata.size]
        result = self.lib.pc_completion_request_json_extract(*args); type(self).native_calls += 1
        if capacities is None: self.assertEqual(result, measured_status)
        if expected is not None: self.assertEqual(result, expected, raw[:180])
        self.assertEqual(source.bytes(), raw)
        if result:
            for output in outputs: self.assertEqual(output.bytes(), bytes([FILL]) * output.size)
            actual = dict(status=result, nodes=None, strings=None, witness=None, metadata=None, fields=None)
        else:
            meta = metadata.bytes()[:32]; self.assertEqual(meta, measured.bytes()[:32])
            sizes = struct.unpack('<8I', meta)
            for buffer, used in zip(outputs, (sizes[2], sizes[3], 128, 32), strict=True):
                self.assertEqual(buffer.bytes()[used:], bytes([FILL]) * (buffer.size - used))
            n, p, f = nodes.bytes()[:sizes[2]], pool.bytes()[:sizes[3]], fields.bytes()[:128]
            if destroy_source: C.memset(source.ptr, 0xd7, source.size)
            witness = self.consume(n, p, f, meta)
            if destroy_source: self.assertEqual(source.bytes(), b'\xd7' * source.size)
            enc = lambda data: base64.b64encode(data).decode()
            actual = dict(status=0, nodes=enc(n), strings=enc(p), witness=witness, metadata=meta, fields=f)
        for buffer in (source, measured, *outputs): buffer.assert_canaries()
        return actual

    def test_01_all_original_values_schema_and_caller_storage(self):
        for (label, raw, exact), want in zip(cases(), self.fixture['observations'], strict=True):
            actual = self.execute(raw); type(self).retained += 1
            if not exact and want['status'] in ADMISSION: self.assertIn(actual['status'], ADMISSION, label)
            else: self.assertEqual(actual['status'], want['status'], label)
            for key in ('nodes', 'strings', 'witness'): self.assertEqual(actual[key], want[key], label)
            if not actual['status']:
                original_meta = struct.unpack('<4I', base64.b64decode(want['parser_metadata']))
                self.assertEqual(struct.unpack('<8I', actual['metadata'])[1:4], original_meta[:3])
            if self.originals:
                live = observe(self.originals, raw)
                self.assertEqual(live, {key: want[key] for key in live}, label)
                type(self).live_parser += 1 + (live['stage'] != 'parser')
                type(self).live_conversion += (live['stage'] != 'parser') + (live['stage'] == 'valid')

    def test_02_value_duplicate_keys_and_parser_error_priority(self):
        rows = dict(directed())
        statuses = {'duplicate-model-valid':0, 'duplicate-model-invalid':SCHEMA, 'escaped-key-overrides':0,
                    'duplicate-context-valid':0, 'duplicate-context-invalid':SCHEMA,
                    'duplicate-settings-valid':0, 'duplicate-settings-invalid':SCHEMA,
                    'duplicate-extra-last-object':0, 'duplicate-extra-last-scalar':SCHEMA,
                    'overwritten-overflow':0x80000004, 'overwritten-surrogate':0x80000001,
                    'unknown-overflow':0x80000004, 'unknown-invalid-utf8':0x80000001,
                    'negative-zero-temperature':0, 'negative-zero-integer':SCHEMA,
                    'request-sequence':0, 'schema-before-policy':0, 'nested-duplicate-role':0,
                    'nested-duplicate-content':0, 'redacted-bytes':0, 'duplicate-redacted-invalid':SCHEMA}
        for label, status in statuses.items(): self.execute(rows[label], expected=status)
        negative_zero = self.execute(rows['negative-zero-temperature'], expected=0)
        self.assertEqual(negative_zero['witness']['temperature'], 1 << 63)

    def test_03_all_capacity_failures_preserve_every_output(self):
        raw = dict(directed())['minimum']; full = self.execute(raw, expected=0)
        sizes = struct.unpack('<8I', full['metadata']); required = [sizes[2], sizes[3], 128, 32]
        for position, size in enumerate(required):
            for short in range(size):
                capacities = required.copy(); capacities[position] = short
                self.execute(raw, capacities=capacities, expected=SMALL)
        for short in range(32):
            source, output = Buffer(raw), Buffer(short, fill=FILL)
            self.assertEqual(self.lib.pc_completion_request_json_size(source.ptr, source.size, output.ptr, output.size), SMALL)
            type(self).native_calls += 1
            self.assertEqual(source.bytes(), raw); self.assertEqual(output.bytes(), bytes([FILL]) * short)
            source.assert_canaries(); output.assert_canaries()
        self.execute(raw, capacities=required, expected=0)
        for raw, status in [(b'null', SCHEMA), (b'{}', SCHEMA), (b'{"model":', 0x80000001),
                            (b'1e9999', 0x80000004), (b'[' * 128 + b'0' + b']' * 128, 0x80000003)]:
            self.execute(raw, capacities=(0, 0, 0, 0), expected=status)

    def test_04_caller_owned_views_survive_source_destruction(self):
        rows = dict(directed())
        for name in ('minimum', 'unicode-null', 'redacted-bytes', 'request-sequence', 'unsigned-limit-extra'):
            actual = self.execute(rows[name], destroy_source=True, expected=0)
            expected = next(row for row in self.fixture['observations'] if row['label'] == 'raw/' + name)
            self.assertEqual(actual['witness'], expected['witness'])
        raw = raw_json(dict(request(), model='', context={'messages':[{'role':'tool'}]}, temperature=3.0, max_tokens=0))
        actual = self.execute(raw, destroy_source=True, expected=0)
        nodes, pool, fields = Buffer(base64.b64decode(actual['nodes'])), Buffer(base64.b64decode(actual['strings'])), Buffer(actual['fields'])
        resolved = Buffer(64, fill=FILL)
        self.assertEqual(self.settings.pc_bedrock_settings_resolve(fields.ptr, fields.size, nodes.ptr, nodes.size, pool.ptr, pool.size, resolved.ptr, resolved.size), 0x80000b11)
        type(self).native_calls += 1; self.assertEqual(resolved.bytes(), bytes([FILL]) * 64)
        for buffer in (nodes, pool, fields, resolved): buffer.assert_canaries()

    def test_05_one_mib_depth_and_forest_profile_boundaries(self):
        rows = dict(directed())
        for name in ('whitespace-boundary', 'model-boundary', 'unknown-boundary', 'content-boundary'):
            self.assertEqual(len(rows[name]), MAX); self.execute(rows[name], expected=0)
        for raw, expected in [(b'', 0x80000001), (b'"\xff"', 0x80000001), (b'1e9999', 0x80000004),
                              (b'[' * 128 + b'0' + b']' * 128, 0x80000003), (rows['forest-capacity'], FOREST_LIMIT)]:
            self.execute(raw, expected=expected)
        for depth in (125, 126, 127, 128):
            name = 'depth-' + str(depth)
            expected = next(row['status'] for row in self.fixture['observations'] if row['label'] == 'raw/' + name)
            self.execute(rows[name], expected=expected)

    def test_06_foreign_guards_and_unaligned_caller_ranges(self):
        raw = dict(directed())['minimum']; expected = self.execute(raw, expected=0)
        sizes = struct.unpack('<8I', expected['metadata']); caps = [sizes[2] + 11, sizes[3] + 11, 139, 43]
        buffers = [Buffer(raw), *[Buffer(size, fill=FILL) for size in caps]]
        base = [item for buffer in buffers for item in (buffer.ptr, buffer.size)]
        for position in range(0, 10, 2):
            for pointer, length, status in [(C.c_void_p(1), MAX + 1, 1), (None, 1, 2), (C.c_void_p((1 << 64) - 8), 16, 3)]:
                args = base.copy(); args[position:position + 2] = [pointer, length]
                self.assertEqual(self.lib.pc_completion_request_json_extract(*args), status << 32); type(self).native_calls += 1
        for first in range(5):
            for second in range(first + 1, 5):
                args = base.copy(); args[2 * second:2 * second + 2] = [buffers[first].ptr, buffers[first].size]
                self.assertEqual(self.lib.pc_completion_request_json_extract(*args), 4 << 32); type(self).native_calls += 1
        s, m = buffers[0], buffers[-1]
        for position in (0, 2):
            for pointer, length, status in [(C.c_void_p(1), MAX + 1, 1), (None, 1, 2), (C.c_void_p((1 << 64) - 8), 16, 3)]:
                args = [s.ptr, s.size, m.ptr, m.size]; args[position:position + 2] = [pointer, length]
                self.assertEqual(self.lib.pc_completion_request_json_size(*args), status << 32); type(self).native_calls += 1
        self.assertEqual(self.lib.pc_completion_request_json_size(s.ptr, s.size, s.ptr, s.size), 4 << 32)
        self.assertEqual(self.lib.pc_completion_request_json_size(None, 0, m.ptr, m.size), 0x80000001)
        self.assertEqual(self.lib.pc_completion_request_json_extract(None, 0, None, 0, None, 0, None, 0, None, 0), 0x80000001)
        type(self).native_calls += 3
        self.assertEqual(s.bytes(), raw)
        for buffer in buffers[1:]: self.assertEqual(buffer.bytes(), bytes([FILL]) * buffer.size)
        for buffer in buffers: buffer.assert_canaries()
        expected_prefixes = [base64.b64decode(expected['nodes']), base64.b64decode(expected['strings']), expected['fields'], expected['metadata']]
        for offset in range(1, 8):
            buffers = [Buffer(bytes([FILL]) * offset + raw), *[Buffer(offset + size, fill=FILL) for size in caps]]
            ptr = lambda buffer: C.c_void_p(buffer.ptr.value + offset)
            args = [item for buffer, length in zip(buffers, [len(raw), *caps], strict=True) for item in (ptr(buffer), length)]
            self.assertEqual(self.lib.pc_completion_request_json_extract(*args), 0); type(self).native_calls += 1
            self.assertEqual(buffers[0].bytes(), bytes([FILL]) * offset + raw)
            for buffer, prefix in zip(buffers[1:], expected_prefixes, strict=True):
                self.assertEqual(buffer.bytes(), bytes([FILL]) * offset + prefix + bytes([FILL]) * (buffer.size - offset - len(prefix)))
            for buffer in buffers: buffer.assert_canaries()

    def test_07_exact_static_closure_and_deterministic_generation(self):
        generator = HIA_ROOT / 'services/generate_completion_request_json.py'
        subprocess.run([sys.executable, '-B', str(generator), '--check'], check=True, capture_output=True, text=True)
        spec = importlib.util.spec_from_file_location('completion_request_json_generator', generator)
        module = importlib.util.module_from_spec(spec); spec.loader.exec_module(module)
        source, manifest = module.compose()
        self.assertEqual(source.encode(), (HIA_ROOT / 'services/completion_request_json.hia').read_bytes())
        self.assertEqual(manifest, json.loads((HIA_ROOT / 'services/completion_request_json.inputs.json').read_text()))
        receipt = self.lib.hia_receipt
        self.assertEqual(receipt['functions'], manifest['selected_function_count'])
        self.assertLessEqual(receipt['functions'], 128); self.assertLessEqual(manifest['assembled_lines'], 16384)
        self.assertEqual(manifest['imported_function_transform'], 'none')
        self.assertEqual(manifest['source_sha256'], receipt['source_sha256'])
        self.assertEqual([item['module'] for item in receipt['inputs']], ['services/completion_request_json'])
        functions = module.split_functions(source.encode(), 'assembled')
        inventory = {row['name']: row for row in manifest['function_inventory']}
        self.assertEqual([row['name'] for row in functions], manifest['selected_functions'])
        for row in functions: self.assertEqual(row['sha256'], inventory[row['name']]['sha256'])
        self.assertGreater(manifest['complete_union_functions'], manifest['selected_function_count'])
        claims = receipt['artifacts']['shared']['claims']; self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used', 'c_codegen_used', 'rust_codegen_used', 'llvm_codegen_used', 'assembler_used'):
            self.assertFalse(claims[key])
        nm = shutil.which('nm'); self.assertIsNotNone(nm)
        symbols = subprocess.check_output([nm, '-D', '--undefined-only', str(self.lib.hia_artifact)], text=True)
        self.assertEqual({line.split()[-1].split('@')[0] for line in symbols.splitlines() if line.strip()},
                         {'abort', 'calloc', 'free', 'memset', 'memcpy', 'memmove'})
        wrapper = module.wrapper_source(); first = module.split_functions(wrapper.encode(), 'test')[0]['source']
        mutations = [wrapper + first, wrapper + 'unparsed\n',
                     wrapper.replace(' = call(', ' = call.indirect(', 1),
                     wrapper.replace('"function":"pc_json_forest_size"', '"function":"missing"', 1),
                     wrapper.replace('"function":"pc_json_forest_size"', '"function":"pc_json_forest_size","function":"pc_json_forest_size"', 1),
                     wrapper + 'fn unused(v0:u64) -> (u64) effects(read,write,trap) entry(entry)\nblock entry(v0:u64)\n  v1:u64 = call(v0) {"function":"missing"}\n  ret(v1)\nend\n']
        for changed in mutations:
            self.assertNotEqual(changed, wrapper)
            with self.assertRaises(ValueError): module.compose(wrapper=changed)
        with tempfile.TemporaryDirectory(prefix='request-json-generation-') as td:
            root = Path(td)
            for record in manifest['source_inputs']:
                for suffix in ('.hia', '.abi.json'):
                    target = root / (record['module'] + suffix); target.parent.mkdir(parents=True, exist_ok=True)
                    shutil.copyfile(HIA_ROOT / (record['module'] + suffix), target)
            for name in ('generate_completion_request_json.py', 'completion_request_json.hia', 'completion_request_json.abi.json', 'completion_request_json.inputs.json'):
                shutil.copyfile(HIA_ROOT / 'services' / name, root / 'services' / name)
            for name in ('generate_json_normalize.py', 'generate_json_number_format.py'):
                shutil.copyfile(HIA_ROOT / 'protocol' / name, root / 'protocol' / name)
            command = [sys.executable, '-B', str(root / 'services/generate_completion_request_json.py'), '--check']
            subprocess.run(command, check=True, capture_output=True, text=True)
            path = root / 'services/context.hia'; data = path.read_text()
            self.assertIn('fn pc_context_validate', data)
            # Unused original functions remain byte-bound in the inventory.
            at = data.index('\n', data.index('fn pc_context_validate')) + 1
            path.write_text(data[:at] + '\n' + data[at:])
            result = subprocess.run(command, capture_output=True, text=True)
            self.assertNotEqual(result.returncode, 0); self.assertIn('generated source differs', result.stderr)

    def test_08_every_allocation_failure_and_private_owner_erasure(self):
        compiler = shutil.which('cc') or shutil.which('gcc'); self.assertIsNotNone(compiler)
        with tempfile.TemporaryDirectory(prefix='request-json-allocator-') as td:
            source, library = Path(td) / 'allocator.c', Path(td) / 'allocator.so'; source.write_text(ALLOCATOR_C)
            subprocess.run([compiler, '-shared', '-fPIC', '-O2', '-Wall', '-Wextra', '-Werror', str(source), '-o', str(library)],
                           check=True, capture_output=True, text=True)
            env = dict(os.environ, LD_PRELOAD=str(library), PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
            result = subprocess.run([sys.executable, '-B', str(Path(__file__).resolve()), '--allocation-probe'],
                                    env=env, capture_output=True, text=True, timeout=120)
            self.assertEqual(result.returncode, 0, result.stderr or result.stdout)
            evidence = json.loads(result.stdout); type(self).allocation = evidence
            self.assertEqual(evidence['status'], 'PASS'); self.assertGreaterEqual(evidence['fault_cases'], 200)
            self.assertEqual((evidence['live_owners'], evidence['dirty_frees']), (0, 0))
            self.assertGreaterEqual(evidence['foreign_before_allocation'], 30)

    def test_09_original_transcript_rejects_mutations(self):
        index = next(i for i, row in enumerate(self.fixture['observations']) if row['stage'] == 'valid')
        changed = copy.deepcopy(self.fixture); changed['observations'][index]['witness']['model'] += '!'
        with self.assertRaisesRegex(ValueError, 'observations differ'): validate_fixture(changed)
        changed = copy.deepcopy(self.fixture); raw = bytearray(base64.b64decode(changed['observations'][index]['nodes'])); raw[-1] ^= 1
        changed['observations'][index]['nodes'] = base64.b64encode(raw).decode()
        with self.assertRaisesRegex(ValueError, 'observations differ'): validate_fixture(changed)
        changed = copy.deepcopy(self.fixture); changed['observations'][index]['source_sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'input identity'): validate_fixture(changed)
        changed = copy.deepcopy(self.fixture); changed['receipt']['execution']['original_conversion_calls'] += 1
        with self.assertRaisesRegex(ValueError, 'observations differ'): validate_fixture(changed)
        changed = copy.deepcopy(self.fixture); changed['receipt']['recorder_sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'recorder identity'): validate_fixture(changed)
        changed = copy.deepcopy(self.fixture); changed['receipt']['support_sha256']['native.py'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'recorder identity'): validate_fixture(changed)
        changed = copy.deepcopy(self.fixture); changed['receipt']['json_original']['bridge_sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'identity changed'): validate_fixture(changed)
        changed = copy.deepcopy(self.fixture); changed['receipt']['request_original']['artifact_sha256'] = '0' * 64
        with self.assertRaisesRegex(ValueError, 'original receipt changed'): validate_fixture(changed)

ALLOCATOR_C = allocator_source() + r'''
typedef uint64_t (*SIZE)(void*,uint64_t,void*,uint64_t);
typedef uint64_t (*EXTRACT)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t request_json_fault(void *fn,const uint64_t *a,uint64_t mode,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t result;
 if(mode==0)result=((SIZE)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3]);
 else result=((EXTRACT)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],
     (void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
 return result;
}
'''

def allocation_probe():
    lib = load_module('services/completion_request_json'); fault = C.CDLL(None).request_json_fault
    fault.argtypes = [C.c_void_p, C.POINTER(C.c_uint64), C.c_uint64, C.c_uint64, C.POINTER(C.c_uint64)]
    fault.restype = C.c_uint64
    rows = dict(directed())
    samples = [rows[name] for name in ('minimum', 'redacted-bytes', 'duplicate-settings-valid', 'unknown-overflow',
               'duplicate-model-invalid', 'negative-zero-temperature', 'unsigned-limit-extra', 'unicode-null', 'forest-capacity')]
    samples += [b'null', b'', b'{"model":', b'[' * 128 + b'0' + b']' * 128]
    paths = faults = maximum_live = maximum_requests = foreign = 0
    entries = [C.cast(lib.pc_completion_request_json_size, C.c_void_p), C.cast(lib.pc_completion_request_json_extract, C.c_void_p)]
    stats = (C.c_uint64 * 6)()
    for raw in samples:
        source, measured = Buffer(raw), Buffer(32)
        result = lib.pc_completion_request_json_size(source.ptr, source.size, measured.ptr, measured.size)
        capacities = [17, 17, 151, 55] if result else [*struct.unpack('<8I', measured.bytes())[2:4], 151, 55]
        for mode in (0, 1):
            for small in (False, True):
                caps = [31 if small else 55] if mode == 0 else capacities.copy()
                if mode == 1 and small: caps[2] = 127
                outputs = [Buffer(size, fill=FILL) for size in caps]
                args = (C.c_uint64 * (2 + 2 * len(outputs)))(*[item for buffer in (source, *outputs) for item in (buffer.ptr.value, buffer.size)])
                before = [buffer.bytes() for buffer in outputs]
                result = fault(entries[mode], args, mode, 0, stats); requests = stats[0]; paths += 1
                maximum_live = max(maximum_live, stats[5]); maximum_requests = max(maximum_requests, requests)
                assert stats[1] == stats[2] and stats[3] == stats[4] == 0, (hex(result), list(stats))
                if result: assert [buffer.bytes() for buffer in outputs] == before
                assert source.bytes() == raw
                for fail in range(1, requests + 1):
                    for buffer in outputs: C.memset(buffer.ptr, FILL, buffer.size)
                    result = fault(entries[mode], args, mode, fail, stats); faults += 1
                    assert result in (ALLOC, FOREST_ALLOC, REQUEST_ALLOC), (raw[:60], mode, fail, hex(result), list(stats))
                    if fail == 1: assert result == ALLOC
                    assert stats[0] >= fail and stats[1] == stats[2] and stats[3] == stats[4] == 0, (fail, list(stats))
                    assert [buffer.bytes() for buffer in outputs] == before
                    assert source.bytes() == raw
                    for buffer in (source, *outputs): buffer.assert_canaries()
                for buffer in (source, measured, *outputs): buffer.assert_canaries()
    for mode in (0, 1):
        source = Buffer(rows['minimum']); outputs = [Buffer(55, fill=FILL)] if mode == 0 else [Buffer(size, fill=FILL) for size in (144, 13, 128, 32)]
        base = [item for buffer in (source, *outputs) for item in (buffer.ptr.value, buffer.size)]
        vectors = []
        for position in range(0, len(base), 2):
            for pointer, size, code in [(1, MAX + 1, 1), (0, 1, 2), ((1 << 64) - 8, 16, 3)]:
                changed = base.copy(); changed[position:position + 2] = [pointer, size]; vectors.append((changed, code))
        for first in range(len(base) // 2):
            for second in range(first + 1, len(base) // 2):
                changed = base.copy(); changed[2 * second:2 * second + 2] = base[2 * first:2 * first + 2]; vectors.append((changed, 4))
        for vector, status in vectors:
            result = fault(entries[mode], (C.c_uint64 * len(vector))(*vector), mode, 1, stats); foreign += 1
            assert result == status << 32 and list(stats) == [0] * 6, (hex(result), list(stats))
            assert source.bytes() == rows['minimum']
            for buffer in outputs: assert buffer.bytes() == bytes([FILL]) * buffer.size
            for buffer in (source, *outputs): buffer.assert_canaries()
    print(json.dumps(dict(status='PASS', paths=paths, fault_cases=faults, maximum_live=maximum_live,
                         maximum_requests=maximum_requests, live_owners=0, dirty_frees=0,
                         foreign_before_allocation=foreign)), flush=True)

if __name__ == '__main__':
    if sys.argv[1:] == ['--allocation-probe']: allocation_probe()
    elif len(sys.argv) == 3 and sys.argv[1] == '--record-original': record(Path(sys.argv[2]))
    else: unittest.main()
