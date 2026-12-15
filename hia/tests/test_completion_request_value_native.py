"""Native CompletionRequest admission against the unchanged original serde owner."""
from __future__ import annotations
import copy, ctypes as C, gzip, hashlib, json, os, random, shutil, struct
import subprocess, sys, tempfile, unittest
from pathlib import Path
from native import Buffer, HIA_ROOT, load_module
from value_forest_fixture import Forest
from completion_request_value_cases import cases, wire, defaults, request, CONFIG, input_digest
from test_context_value_native import typed_value, witness as context_witness, allocator_source
import build_completion_request_value_oracle as original

HERE = Path(__file__).resolve().parent
MAX = 1 << 20
FOREST, INDEX, SCHEMA, SMALL, ALLOC, LIMIT = range(0x80000e01, 0x80000e07)
FILL = 0xa5
DIRECTED = HERE / 'data/completion_request_value_directed.json.gz'
DIRECTED_SCHEMA = 'pipecat.hia.completion-request-directed.v1'

def fixture():
    return original.validate_fixture(json.loads(gzip.decompress((HERE / 'data/completion_request_value_original.json.gz').read_bytes())))

def directed_cases():
    rows = []
    def add(label, value): rows.append((label + '/' + str(len(rows)), copy.deepcopy(value)))
    payloads = dict(model='unicode é😀\x00', system_instruction='', temperature=-0.0,
                    max_tokens=(1 << 64) - 1, top_p=1, top_k=0,
                    frequency_penalty=-9, presence_penalty=(1 << 63) + 1, seed=-(1 << 63),
                    filter_incomplete_user_turns=True, user_turn_completion_config=CONFIG)
    for name, payload in payloads.items():
        for state in ({'not_given':None}, {'null':None}, {'value':None}, {'value':0},
                      {'not_given':[]}, {'null':False}, {'unknown':None},
                      {'not_given':None, 'null':None}, ['value'], False, 0.0, 2.0):
            for form in ('object', 'sequence'):
                for content in ('absent', None, payload):
                    item = defaults()
                    value = ({'state':state} if content == 'absent' else {'state':state, 'value':content}) if form == 'object' else ([state] if content == 'absent' else [state, content])
                    if name == 'model': item['base']['model'] = value
                    else: item[name] = value
                    add('external-setting-' + name + '-' + form, dict(request(), settings=item))
    rng = random.Random(0x435251464c4f4154)
    numbers = [0, 1, -1, (1 << 53) - 1, (1 << 53), (1 << 53) + 1,
               (1 << 63) - 1, (1 << 63), (1 << 64) - 1, -(1 << 63)]
    numbers += [rng.randrange(-(1 << 63), 1 << 64) for _ in range(160)]
    numbers += [struct.unpack('<d', struct.pack('<Q', bits))[0] for bits in
                [0, 1, 0x8000000000000000, 0x8000000000000001, 0x0010000000000000,
                 0x3ff0000000000001, 0x7fefffffffffffff, 0xffefffffffffffff]]
    for number in numbers:
        add('request-number-to-f64', dict(request(), temperature=number))
        item = defaults(); item['temperature'] = dict(state='value', value=number)
        item['top_p'] = dict(state='value', value=number)
        add('setting-number-to-f64', dict(request(), settings=item))
    for field in CONFIG:
        value = dict(CONFIG); del value[field]
        item = defaults(); item['user_turn_completion_config'] = dict(state='value', value=value)
        add('config-missing-' + field, dict(request(), settings=item))
    for context in ({'messages':[{'role':'tool'}]}, {'messages':[{'role':'assistant','tool_calls':[{'id':'','name':'','arguments':[]}]}]},
                    {'tools':[{'name':'','description':'','parameters':[]}]}, {}, []):
        add('schema-is-not-policy', dict(request(), context=context, model='', temperature=3.0, max_tokens=0))
    return rows

def validate_directed(value):
    if value['schema'] != DIRECTED_SCHEMA or value['recorder_sha256'] != original.digest(__file__):
        raise ValueError('directed request recorder identity changed')
    original.validate_receipt(value['receipt'])
    rows = directed_cases(); observed = value['observations']
    if value['cases_sha256'] != input_digest(rows) or len(rows) != len(observed):
        raise ValueError('directed request input set changed')
    for (label, data), row in zip(rows, observed, strict=True):
        if row['label'] != label or row['input_sha256'] != original.wire_digest(*wire(data)):
            raise ValueError('directed request input identity changed')
        if row['schema_status'] not in (0, SCHEMA) or (row['schema_status'] and row['witness'] is not None):
            raise ValueError('invalid directed request observation')
    if value['execution'] != original.execution(observed):
        raise ValueError('directed request observations changed')
    return value

def record_directed(path):
    library = original.load(os.environ['PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE'])
    rows = directed_cases(); observed = []
    before = original.digest(__file__)
    for label, value in rows:
        buffers = wire(value)
        observed.append(dict(label=label, input_sha256=original.wire_digest(*buffers), **original.observe(library, *buffers)))
    if original.digest(__file__) != before: raise ValueError('recorder changed while running original')
    value = dict(schema=DIRECTED_SCHEMA, receipt=library.receipt, recorder_sha256=before,
                 cases_sha256=input_digest(rows), execution=original.execution(observed), observations=observed)
    validate_directed(value); path = Path(path); path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(gzip.compress((json.dumps(value, sort_keys=True, separators=(',', ':')) + '\n').encode(), mtime=0))
    print(json.dumps(dict(status='PASS', path=str(path), fixture_sha256=original.digest(path), **value['execution'])), flush=True)

def fields_witness(fields, nodes, pool, context):
    u = lambda at: struct.unpack_from('<I', fields, at)[0]
    q = lambda at: struct.unpack_from('<Q', fields, at)[0]
    def string(at):
        position, length = u(at), u(at + 4)
        if position > len(pool) or length > len(pool) - position: raise AssertionError('invalid request string span')
        return pool[position:position + length].decode()
    def optional(flag, at, floating=False):
        if u(flag) not in (0, 1): raise AssertionError('invalid request Option flag')
        if not u(flag):
            if fields[at:at + 8] != bytes(8): raise AssertionError('inactive Option payload')
            return None
        return q(at) if floating else string(at)
    def setting(tag_at, at, number=False):
        tag = u(tag_at)
        if tag not in (0, 1, 2): raise AssertionError('invalid request Setting tag')
        if tag != 2:
            if fields[at:at + 8] != bytes(8): raise AssertionError('inactive Setting payload')
            return [tag, None]
        return [tag, q(at) if number else string(at)]
    if u(0) != 1 or any(u(at) for at in (60, 100, 124)): raise AssertionError('invalid request version/reserved fields')
    if u(48) not in (0, 1) or (not u(48) and u(56)): raise AssertionError('invalid request max_tokens Option')
    extras = lambda at: ['obj', []] if u(at) == 0xffffffff else typed_value(nodes, pool, u(at))
    return dict(model=string(8), system_instruction=optional(24, 28), temperature=optional(72, 80, True),
                max_tokens=u(56) if u(48) else None, setting_model=setting(4, 16),
                setting_system_instruction=setting(36, 40), setting_temperature=setting(76, 88, True),
                setting_max_tokens=setting(52, 64, True), setting_top_p=setting(96, 104, True),
                unsupported_mask=u(120), request_extra=extras(112), settings_extra=extras(116), context=context)

class CompletionRequestValueTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.lib = load_module('services/completion_request_value')
        cls.context = load_module('services/context_value')
        cls.settings = load_module('services/bedrock_settings')
        cls.native_calls = cls.retained = cls.live = cls.directed = 0; cls.allocation = None
        path = os.environ.get('PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE')
        cls.oracle = original.load(path) if path else None

    @classmethod
    def tearDownClass(cls):
        print(json.dumps(dict(completion_request_retained=cls.retained, directed_original=cls.directed,
                             fresh_original_calls=cls.live, native_calls=cls.native_calls, allocation=cls.allocation)), flush=True)

    def execute(self, value=None, *, buffers=None, capacities=(151, 39), expected=None):
        nodes, pool, root = wire(value) if buffers is None else buffers
        n, p = Buffer(nodes), Buffer(pool); fields, meta = [Buffer(size, fill=FILL) for size in capacities]
        result = self.lib.pc_completion_request_value_extract(n.ptr, n.size, p.ptr, p.size, root,
            fields.ptr, fields.size, meta.ptr, meta.size); type(self).native_calls += 1
        if expected is not None: self.assertEqual(result, expected)
        if result:
            self.assertEqual(fields.bytes(), b'\xa5' * fields.size); self.assertEqual(meta.bytes(), b'\xa5' * meta.size)
            observed = None
        else:
            self.assertEqual(fields.bytes()[128:], b'\xa5' * (fields.size - 128))
            self.assertEqual(meta.bytes()[16:], b'\xa5' * (meta.size - 16))
            version, context_root, dbytes, pbytes = struct.unpack('<4I', meta.bytes()[:16])
            self.assertEqual(version, 1); self.assertLess(context_root, len(nodes) // 48)
            self.assertLessEqual(dbytes, MAX); self.assertLessEqual(pbytes, MAX)
            d, q, m = Buffer(dbytes), Buffer(pbytes), Buffer(32)
            status = self.context.pc_context_value_extract(n.ptr, n.size, p.ptr, p.size, context_root,
                d.ptr, d.size, q.ptr, q.size, m.ptr, m.size); type(self).native_calls += 1
            self.assertEqual(status, 0)
            sizes = struct.unpack('<8I', m.bytes()); self.assertEqual(sizes[:2], (dbytes, pbytes)); self.assertEqual(sizes[6], context_root)
            observed = fields_witness(fields.bytes()[:128], nodes, pool, context_witness(d.bytes(), q.bytes(), nodes, pool))
            for buffer in (d, q, m): buffer.assert_canaries()
        self.assertEqual((n.bytes(), p.bytes()), (nodes, pool))
        for buffer in (n, p, fields, meta): buffer.assert_canaries()
        return dict(schema_status=result, witness=observed)

    def test_01_original_full_schema_and_witness(self):
        value = fixture()
        for (label, data), row in zip(cases(), value['observations'], strict=True):
            actual = self.execute(data)
            self.assertEqual(actual, {key:row[key] for key in actual}, label); type(self).retained += 1
            if self.oracle:
                fresh = original.observe(self.oracle, *wire(data)); type(self).live += 1 + (fresh['schema_status'] == 0)
                self.assertEqual(fresh, actual, label)

    def test_02_additional_original_adjacency_and_float_conversions(self):
        value = validate_directed(json.loads(gzip.decompress(DIRECTED.read_bytes())))
        for (label, data), row in zip(directed_cases(), value['observations'], strict=True):
            actual = self.execute(data)
            self.assertEqual(actual, {key:row[key] for key in actual}, label); type(self).directed += 1
            if self.oracle:
                fresh = original.observe(self.oracle, *wire(data)); type(self).live += 1 + (fresh['schema_status'] == 0)
                self.assertEqual(fresh, actual, label)

    def test_03_schema_admission_precedes_provider_policy(self):
        examples = [(dict(request(), model=''), 0x80000b11), (dict(request(), max_tokens=0), 0x80000b12),
                    (dict(request(), temperature=3.0), 0x80000b13),
                    (dict(request(), settings=dict(defaults(), top_k=dict(state='value', value=0))), 0x80000b14)]
        for value, expected in examples:
            value['context'] = {'messages':[{'role':'tool'}]}
            self.execute(value, expected=0)
            nodes, pool, root = wire(value); n, p, fields, meta = Buffer(nodes), Buffer(pool), Buffer(128), Buffer(16)
            self.assertEqual(self.lib.pc_completion_request_value_extract(n.ptr,n.size,p.ptr,p.size,root,fields.ptr,fields.size,meta.ptr,meta.size),0)
            out = Buffer(64, fill=FILL)
            self.assertEqual(self.settings.pc_bedrock_settings_resolve(fields.ptr,fields.size,n.ptr,n.size,p.ptr,p.size,out.ptr,out.size),expected)
            self.assertEqual(out.bytes(),b'\xa5'*64)
            for buffer in (n,p,fields,meta,out): buffer.assert_canaries()

    def test_04_short_outputs_and_error_atomicity(self):
        examples = [request(), dict(request(), settings=defaults(), temperature=-0.0,
                                   context={'messages':[{'role':'assistant','content':[{'type':'bedrock_redacted','data':[0,255]}]}]})]
        for value in examples:
            for short in range(128): self.execute(value, capacities=(short,16), expected=SMALL)
            for short in range(16): self.execute(value, capacities=(128,short), expected=SMALL)
            self.execute(value, capacities=(128,16), expected=0)
        for value in [None, {}, dict(request(),settings={}), dict(request(),context={'messages':None}), dict(request(),temperature='x')]:
            self.execute(value, capacities=(0,0), expected=SCHEMA)

    def test_05_selected_subtrees_and_complete_forest_admission(self):
        value = dict(request(), temperature=-0.0)
        forest = Forest(); forest.add(None); container = forest.add({'request':value,'z':False}); forest.add('tail')
        nodes, pool = forest.wire(); root = container + 1
        self.assertEqual(self.execute(buffers=(nodes,pool,root))['witness'], self.execute(value)['witness'])
        for index in (len(nodes)//48,0xffffffff): self.execute(buffers=(nodes,pool,index),expected=INDEX)
        self.execute(buffers=(b'',b'',0),expected=INDEX)
        for malformed in (nodes[:-1],nodes+b'\0',nodes[:40]+b'\x01'+nodes[41:]):
            self.execute(buffers=(malformed,pool,root),expected=FOREST)
        malformed = bytearray(nodes); struct.pack_into('<II',malformed,len(nodes)-48+16,len(pool),1)
        self.execute(buffers=(bytes(malformed),pool+b'\xff',root),expected=FOREST)

    def test_06_context_size_profiles_without_semantic_policy(self):
        nodes,pool,root=wire(request())
        self.execute(buffers=(nodes,pool+b'\xa5'*(MAX-len(pool)),root),expected=0)
        value=dict(request(),context={'messages':[{'role':'assistant','content':[{'type':'bedrock_redacted','data':[255]}]}]})
        nodes,pool,root=wire(value)
        self.execute(buffers=(nodes,pool+b'\xa5'*(MAX-1-len(pool)),root),expected=0)
        self.execute(buffers=(nodes,pool+b'\xa5'*(MAX-len(pool)),root),capacities=(0,0),expected=LIMIT)

    def test_07_foreign_guards_and_unaligned_ranges(self):
        nodes,pool,root=wire(request()); buffers=[Buffer(nodes),Buffer(pool),Buffer(151,fill=FILL),Buffer(39,fill=FILL)]
        n,p,f,m=buffers; base=[n.ptr,n.size,p.ptr,p.size,root,f.ptr,f.size,m.ptr,m.size]; positions=[0,2,5,7]
        for position in positions:
            for pointer,size,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(),1,2),(C.c_void_p((1<<64)-8),16,3)]:
                args=base.copy();args[position:position+2]=[pointer,size]
                self.assertEqual(self.lib.pc_completion_request_value_extract(*args),status<<32)
        for first in range(4):
            for second in range(first+1,4):
                if second<2: continue
                args=base.copy();args[positions[second]:positions[second]+2]=[buffers[first].ptr,buffers[first].size]
                self.assertEqual(self.lib.pc_completion_request_value_extract(*args),4<<32)
        for buffer in (f,m):self.assertEqual(buffer.bytes(),b'\xa5'*buffer.size)
        for buffer in buffers:buffer.assert_canaries()
        for offset in range(1,8):
            n,p=Buffer(b'\xa5'*offset+nodes),Buffer(b'\xa5'*offset+pool)
            f,m=Buffer(offset+151,fill=FILL),Buffer(offset+39,fill=FILL)
            ptr=lambda buffer:C.c_void_p(buffer.ptr.value+offset)
            self.assertEqual(self.lib.pc_completion_request_value_extract(ptr(n),len(nodes),ptr(p),len(pool),root,ptr(f),151,ptr(m),39),0)
            for buffer,used in ((f,128),(m,16)):
                self.assertEqual(buffer.bytes()[:offset],b'\xa5'*offset)
                self.assertEqual(buffer.bytes()[offset+used:],b'\xa5'*(buffer.size-offset-used))
            self.assertEqual((n.bytes(),p.bytes()),(b'\xa5'*offset+nodes,b'\xa5'*offset+pool))
            for buffer in (n,p,f,m):buffer.assert_canaries()

    def test_08_generation_receipt_and_original_mutation_controls(self):
        subprocess.run([sys.executable,'-B',str(HIA_ROOT/'services/generate_completion_request_value.py'),'--check'],check=True,capture_output=True,text=True)
        claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
        for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[key])
        value=fixture();index=next(i for i,row in enumerate(value['observations']) if row['schema_status']==0)
        changed=copy.deepcopy(value);changed['observations'][index]['witness']['unsupported_mask']^=1
        with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)
        changed=copy.deepcopy(value);changed['receipt']['execution']['original_conversion_calls']+=1
        with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)
        value=validate_directed(json.loads(gzip.decompress(DIRECTED.read_bytes())))
        changed=copy.deepcopy(value);changed['execution']['original_conversion_calls']+=1
        with self.assertRaisesRegex(ValueError,'observations changed'):validate_directed(changed)
        changed=copy.deepcopy(value);changed['recorder_sha256']='0'*64
        with self.assertRaisesRegex(ValueError,'recorder identity'):validate_directed(changed)

    def test_09_every_allocation_failure_is_atomic_and_clears_private_owners(self):
        compiler=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(compiler)
        with tempfile.TemporaryDirectory(prefix='completion-request-alloc-') as directory:
            source,library=Path(directory)/'alloc.c',Path(directory)/'alloc.so';source.write_text(ALLOCATOR_C)
            subprocess.run([compiler,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
            env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
            result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=60)
            self.assertEqual(result.returncode,0,result.stderr or result.stdout);value=json.loads(result.stdout);type(self).allocation=value
            self.assertEqual(value['status'],'PASS');self.assertGreaterEqual(value['fault_cases'],25)

ALLOCATOR_C=allocator_source()+r'''
typedef uint64_t (*REQUEST)(void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t,void*,uint64_t);
uint64_t completion_request_fault(void *fn,const uint64_t *a,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t result=((REQUEST)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(void*)(uintptr_t)a[5],a[6],(void*)(uintptr_t)a[7],a[8]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''

def allocation_probe():
    lib=load_module('services/completion_request_value');fault=C.CDLL(None).completion_request_fault
    fault.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.POINTER(C.c_uint64)];fault.restype=C.c_uint64
    config=defaults();config['user_turn_completion_config']=dict(state='value',value=CONFIG)
    samples=[wire(value) for value in [request(),None,{},dict(request(),settings={}),
        dict(request(),settings=config,context={'messages':[{'role':'tool'}]}),
        dict(request(),context={'messages':[{'role':'assistant','content':[{'type':'bedrock_redacted','data':[0,255]}]}]})]]
    nodes,pool,root=samples[-1];samples.append((nodes,pool+b'\xa5'*(MAX-len(pool)),root))
    samples += [(b'',b'',0),(b'\0',b'',0)]
    paths=faults=maximum=request_max=0
    for nodes,pool,root in samples:
        for small in (False,True):
            n,p=Buffer(nodes),Buffer(pool);f,m=Buffer(0 if small else 151,fill=FILL),Buffer(39,fill=FILL)
            args=(C.c_uint64*9)(n.ptr.value,n.size,p.ptr.value,p.size,root,f.ptr.value,f.size,m.ptr.value,m.size)
            stats=(C.c_uint64*6)();fn=C.cast(lib.pc_completion_request_value_extract,C.c_void_p)
            before=[buffer.bytes() for buffer in (f,m)]
            result=fault(fn,args,0,stats);requests=stats[0];paths+=1;maximum=max(maximum,stats[5]);request_max=max(request_max,requests)
            assert stats[1]==stats[2] and stats[3]==stats[4]==0,(hex(result),list(stats))
            if result:assert [buffer.bytes() for buffer in (f,m)]==before
            for fail in range(1,requests+1):
                for buffer in (f,m):C.memset(buffer.ptr,FILL,buffer.size)
                result=fault(fn,args,fail,stats);faults+=1
                assert result==ALLOC,(fail,hex(result),list(stats))
                assert [buffer.bytes() for buffer in (f,m)]==before
                assert stats[1]==stats[2] and stats[3]==stats[4]==0,(fail,list(stats))
                assert (n.bytes(),p.bytes())==(nodes,pool)
                for buffer in (n,p,f,m):buffer.assert_canaries()
    print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults,maximum_requests=request_max,
                         maximum_live=maximum,live_owners=0,dirty_frees=0)),flush=True)

if __name__=='__main__':
    if len(sys.argv)==2 and sys.argv[1]=='--allocation-probe':allocation_probe()
    elif len(sys.argv)==3 and sys.argv[1]=='--record-directed':record_directed(sys.argv[2])
    else:unittest.main()
