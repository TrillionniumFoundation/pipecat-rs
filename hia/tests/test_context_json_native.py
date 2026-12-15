"""Retain and replay real raw-JSON -> Value -> Context oracle composition."""
from __future__ import annotations
import ast,copy,ctypes as C,gzip,hashlib,json,os,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
from json_forest_cases import cases as json_cases
from context_value_cases import cases as context_cases
import build_json_forest_oracle as json_original
import build_context_value_oracle as context_original
HERE=Path(__file__).resolve().parent
MAX=1<<20
ALLOC,FOREST_ALLOC,CONTEXT_ALLOC=0x80000d01,0x80000b02,0x80000c05
SCHEMA,FOREST_LIMIT=0x80000c03,0x80000b03
ADMISSION={0x80000001,0x80000003,0x80000004}
DATA=HERE/'data/context_json_original.json.gz'
FIXTURE_SCHEMA='pipecat.hia.context-json-fixture.v1'

def directed():
 rows=[b'{}',b'{"messages":[]}',b'[[],null,null]',
  b'{"messages":null,"messages":[]}',b'{"messages":[],"messages":null}',
  b'{"messages":false,"\\u006dessages":[]}',b'{"messages":1e9999,"messages":[]}',
  b'{"messages":"\\ud800","messages":[]}',
  b'{"messages":[{"role":"user","role":"assistant","content":[{"type":"thinking","text":"x","signature":null}]}]}',
  b'{"messages":[{"role":"assistant","role":"user","content":[{"type":"thinking","text":"x","signature":null}]}]}',
  b'{"messages":[{"role":"assistant","content":[{"type":"input_audio","type":"text","text":"hello"}]}]}',
  b'{"messages":[{"role":"user","content":[{"type":"text","type":"input_audio","data":"x","format":"wav"}]}]}',
  b'{"tools":[{"name":"x","parameters":[]}],"tools":[]}',
  b'{"tools":null,"tools":[{"name":"x","parameters":{},"description":""}]}',
  b'{"messages":[["assistant",null,[],null,null]]}',
  b'{"messages":[{"role":{"user":null},"content":"hello"}]}',
  b'{"messages":[{"role":"assistant","content":[{"type":"bedrock_redacted","data":[0,255]}]}]}',
  b'{"messages":[{"role":"assistant","content":[{"type":"bedrock_redacted","data":[0.0]}]}]}',
  b'{"messages":[{"role":"assistant","content":[{"type":"bedrock_redacted","data":[-0]}]}]}',
  b'{"messages":[{"role":"assistant","tool_calls":[{"id":"i","name":"n","arguments":{"u":18446744073709551615,"f":-0}}]}]}',
  b'{"unknown":{"a":1e9999},"messages":[]}',
  b'{"messages":[{"role":"user","content":"\\u00e9\\ud83d\\ude00\\u0000"}]}',
  b' '*(MAX-2)+b'{}',b'['*127+b'0'+b']'*127,b'['*128+b'0'+b']'*128,
  b'['+b','.join([b'null']*(MAX//48))+b']']
 for prefix,suffix in [(b'{"messages":[{"role":"user","content":"',b'"}]}'),(b'{"unknown":"',b'","messages":[]}')]:
  rows.append(prefix+b'x'*(MAX-len(prefix)-len(suffix))+suffix)
 return rows

def cases():
 rows=[('json/'+label,raw,exact) for label,raw,exact in json_cases()]
 for label,value in context_cases():
  raw=json.dumps(value,ensure_ascii=False,allow_nan=False,separators=(',',':')).encode()
  if len(raw)<=MAX:rows.append(('context/'+label,raw,True))
 rows.extend(('directed/'+str(i),raw,True) for i,raw in enumerate(directed()))
 if len({label for label,_,_ in rows})!=len(rows):raise ValueError('duplicate raw Context label')
 return rows

def input_digest(rows):
 value=hashlib.sha256()
 for label,raw,exact in rows:
  value.update(label.encode()+b'\0'+bytes([exact]));value.update(len(raw).to_bytes(8,'little'));value.update(raw)
 return value.hexdigest()
def observations_digest(rows):return hashlib.sha256(json.dumps(rows,sort_keys=True,separators=(',',':')).encode()).hexdigest()
def execution(rows):
 parsed=sum(row['stage']!='parser' for row in rows);schema=sum(row['stage'] in ('valid','semantic') for row in rows)
 return dict(cases=len(rows),parsed_values=parsed,schema_success=schema,valid_contexts=sum(row['stage']=='valid' for row in rows),
  original_parser_calls=len(rows)+parsed,original_conversion_calls=parsed+schema,original_validation_calls=2*schema,observations_sha256=observations_digest(rows))
def original_libraries():
 paths=[os.environ.get('PIPECAT_JSON_FOREST_ORACLE'),os.environ.get('PIPECAT_CONTEXT_VALUE_ORACLE')]
 if any(paths) and not all(paths):raise RuntimeError('fresh Context JSON comparison requires both original libraries')
 return (json_original.load(paths[0]),context_original.load(paths[1])) if all(paths) else None

def observe(libraries,raw):
 parser,context=libraries;source,metadata=Buffer(raw),Buffer(16,fill=0xa5)
 result=parser.oracle_json_forest(source.ptr,source.size,None,0,None,0,metadata.ptr,metadata.size,0)
 if result:
  if result not in ADMISSION|{FOREST_LIMIT}:raise ValueError('unexpected original parser refusal: '+hex(result))
  if metadata.bytes()!=b'\xa5'*16 or source.bytes()!=raw:raise ValueError('original parser failure changed caller bytes')
  source.assert_canaries();metadata.assert_canaries();return dict(status=result,stage='parser')
 count,node_bytes,string_bytes,tokens=struct.unpack('<4I',metadata.bytes())
 if not 0<count<=MAX//48 or node_bytes!=count*48 or string_bytes>MAX or not 0<tokens<=MAX//32:raise ValueError('invalid original forest sizes')
 nodes,pool=Buffer(node_bytes),Buffer(string_bytes);before=metadata.bytes()
 result=parser.oracle_json_forest(source.ptr,source.size,nodes.ptr,nodes.size,pool.ptr,pool.size,metadata.ptr,metadata.size,1)
 if result or metadata.bytes()!=before or source.bytes()!=raw:raise ValueError('original forest publication changed its measured result')
 for buffer in (source,metadata,nodes,pool):buffer.assert_canaries()
 result=context_original.observe(context,nodes.bytes(),pool.bytes(),0)
 if result['schema_status']:return dict(status=result['schema_status'],stage='schema')
 return dict(status=result['validation'],stage='semantic' if result['validation'] else 'valid')

def validate_fixture(value):
 if value['schema']!=FIXTURE_SCHEMA:raise ValueError('unknown raw Context original fixture')
 receipt=value['receipt']
 if receipt['recorder_sha256']!=json_original.digest(__file__) or receipt['production_dependency'] is not False:raise ValueError('Context JSON recorder identity changed')
 json_original.validate_receipt(receipt['json_original']);context_original.validate_receipt(receipt['context_original'])
 rows,observed=cases(),value['observations']
 if value['cases_sha256']!=input_digest(rows) or len(rows)!=len(observed):raise ValueError('Context JSON input corpus changed')
 allowed={'parser':ADMISSION|{FOREST_LIMIT},'schema':{SCHEMA},'semantic':set(range(0x80000b10,0x80000b21)),'valid':{0}}
 for (label,raw,exact),row in zip(rows,observed,strict=True):
  if (row['label'],row['source_sha256'],row['exact_error_class'])!=(label,hashlib.sha256(raw).hexdigest(),exact):raise ValueError('Context JSON input identity changed')
  if row['status'] not in allowed.get(row['stage'],set()):raise ValueError('unexpected original Context JSON result')
 if receipt['execution']!=execution(observed):raise ValueError('Context JSON observations differ from execution receipt')
 return value
def fixture():return validate_fixture(json.loads(gzip.decompress(DATA.read_bytes())))

def record(path):
 libraries=original_libraries()
 if libraries is None:raise RuntimeError('recording requires both source-bound original shared libraries')
 recorder_hash=json_original.digest(__file__);rows=cases()
 observations=[dict(label=label,source_sha256=hashlib.sha256(raw).hexdigest(),exact_error_class=exact,**observe(libraries,raw)) for label,raw,exact in rows]
 if json_original.digest(__file__)!=recorder_hash:raise ValueError('recorder changed during original execution')
 for library,original in zip(libraries,(json_original,context_original)):
  original.validate_receipt(library.receipt)
  if original.digest(library._name)!=library.receipt['artifact_sha256']:raise ValueError('original library changed during recording')
 receipt=dict(recorder_sha256=recorder_hash,production_dependency=False,json_original=libraries[0].receipt,context_original=libraries[1].receipt,execution=execution(observations))
 value=dict(schema=FIXTURE_SCHEMA,receipt=receipt,cases_sha256=input_digest(rows),observations=observations);validate_fixture(value)
 path.parent.mkdir(parents=True,exist_ok=True);path.write_bytes(gzip.compress((json.dumps(value,sort_keys=True,separators=(',',':'))+'\n').encode(),mtime=0))
 print(json.dumps(dict(status='PASS',fixture=str(path),fixture_sha256=json_original.digest(path),**receipt['execution'])),flush=True)

class ContextJsonTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('services/context_json');cls.fixture=fixture();cls.originals=original_libraries()
  cls.native_calls=cls.retained=cls.live_parser=cls.live_conversion=cls.live_validation=0;cls.allocation=None
 @classmethod
 def tearDownClass(cls):
  load_module('services/context_json')
  print(json.dumps(dict(context_json_retained=cls.retained,native_calls=cls.native_calls,live_original_parser_calls=cls.live_parser,
   live_original_conversion_calls=cls.live_conversion,live_original_validation_calls=cls.live_validation,allocation=cls.allocation)),flush=True)
 def execute(self,raw,expected=None):
  source=Buffer(raw);result=self.lib.pc_context_json_validate(source.ptr,source.size);type(self).native_calls+=1
  self.assertEqual(source.bytes(),raw);source.assert_canaries()
  if expected is not None:self.assertEqual(result,expected,raw[:180])
  return result
 def test_01_all_retained_pipeline_results_and_fresh_original_libraries(self):
  rows=cases()
  for (label,raw,exact),want in zip(rows,self.fixture['observations'],strict=True):
   status=self.execute(raw);type(self).retained+=1
   if not exact and want['status'] in ADMISSION:self.assertIn(status,ADMISSION,label)
   else:self.assertEqual(status,want['status'],label)
   if self.originals:
    live=observe(self.originals,raw);self.assertEqual(live,{key:want[key] for key in ('status','stage')},label)
    parsed=live['stage']!='parser';schema=live['stage'] in ('valid','semantic')
    type(self).live_parser+=1+parsed;type(self).live_conversion+=parsed+schema;type(self).live_validation+=2*schema
 def test_02_duplicate_keys_follow_value_then_context_semantics(self):
  rows=directed()
  for index,expected in [(3,0),(4,SCHEMA),(5,0),(6,0x80000004),(7,0x80000001),(8,0),(9,0x80000b1a),
                         (10,0),(11,0),(12,0),(13,0),(14,0),(15,0),(16,0),(17,SCHEMA),(18,SCHEMA),(19,0)]:
   self.execute(rows[index],expected)
 def test_03_source_profile_admission_and_maximum_input_preservation(self):
  for raw,status in [(b'',0x80000001),(b'null',SCHEMA),(b'{"messages":}',0x80000001),
                     (b'1e9999',0x80000004),(b'"\xff"',0x80000001),
                     (b'['*128+b'0'+b']'*128,0x80000003),
                     (b'['+b','.join([b'null']*(MAX//48))+b']',FOREST_LIMIT)]:
   self.execute(raw,status)
  for raw in (directed()[22],directed()[-2],directed()[-1]):
   self.assertEqual(len(raw),MAX);self.execute(raw,0)
  self.execute(b' '*(MAX-1)+b'{}',1<<32)
 def test_04_foreign_ranges_precede_all_native_allocation(self):
  for pointer,length,status in [(C.c_void_p(1),MAX+1,1),(None,1,2),(C.c_void_p((1<<64)-8),16,3)]:
   self.assertEqual(self.lib.pc_context_json_validate(pointer,length),status<<32)
  self.assertEqual(self.lib.pc_context_json_validate(None,0),0x80000001)
 def test_05_unaligned_immutable_input(self):
  for raw,expected in [(b'{"messages":null,"messages":[]}',0),(b'{"messages":null}',SCHEMA),
                       (b'{"messages":[{"role":"tool"}]}',0x80000b1c)]:
   for offset in range(1,8):
    source=Buffer(b'\xa5'*offset+raw);ptr=C.c_void_p(source.ptr.value+offset)
    self.assertEqual(self.lib.pc_context_json_validate(ptr,len(raw)),expected)
    self.assertEqual(source.bytes(),b'\xa5'*offset+raw);source.assert_canaries()
 def test_06_direct_native_closure_and_deterministic_generation(self):
  self.assertIs(load_module('services/context_json'),self.lib)
  receipt=self.lib.hia_receipt;self.assertLessEqual(receipt['functions'],128)
  modules={item['module'] for item in receipt['inputs']}
  self.assertTrue({'protocol/json_forest','services/context_value','services/context','services/context_json'}<=modules)
  claims=receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[key])
  subprocess.run([sys.executable,'-B',str(HIA_ROOT/'services/generate_context_json.py'),'--check'],check=True,capture_output=True,text=True)
  nm=shutil.which('nm');self.assertIsNotNone(nm)
  symbols=subprocess.check_output([nm,'-D','--undefined-only',str(self.lib.hia_artifact)],text=True)
  self.assertEqual({line.split()[-1].split('@')[0] for line in symbols.splitlines() if line.strip()},
                   {'abort','calloc','free','memset','memcpy','memmove'})
 def test_07_every_allocation_failure_and_full_owner_erasure(self):
  cc=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(cc)
  with tempfile.TemporaryDirectory(prefix='context-json-alloc-') as td:
   source,library=Path(td)/'alloc.c',Path(td)/'alloc.so';source.write_text(ALLOCATOR_C)
   subprocess.run([cc,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=90)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout);evidence=json.loads(result.stdout);type(self).allocation=evidence
   self.assertEqual(evidence['status'],'PASS');self.assertGreaterEqual(evidence['fault_cases'],100)
   self.assertEqual((evidence['live_owners'],evidence['dirty_frees']),(0,0))
 def test_08_original_transcript_binding_rejects_mutations(self):
  index=next(i for i,row in enumerate(self.fixture['observations']) if row['stage']=='valid')
  changed=copy.deepcopy(self.fixture);changed['observations'][index].update(status=SCHEMA,stage='schema')
  with self.assertRaisesRegex(ValueError,'observations differ'):validate_fixture(changed)
  changed=copy.deepcopy(self.fixture);changed['observations'][index]['source_sha256']='0'*64
  with self.assertRaisesRegex(ValueError,'input identity'):validate_fixture(changed)
  changed=copy.deepcopy(self.fixture);changed['receipt']['execution']['original_parser_calls']+=1
  with self.assertRaisesRegex(ValueError,'observations differ'):validate_fixture(changed)
  changed=copy.deepcopy(self.fixture);changed['receipt']['json_original']['bridge_sha256']='0'*64
  with self.assertRaisesRegex(ValueError,'identity changed'):validate_fixture(changed)

def allocator_source():
 for node in ast.parse((HERE/'test_aws_sigv4_native.py').read_text()).body:
  if isinstance(node,ast.Assign) and any(isinstance(target,ast.Name) and target.id=='ALLOCATOR_C' for target in node.targets):
   return ast.literal_eval(node.value).split('typedef uint64_t (*F4)')[0]
 raise ValueError('shared test allocator missing')
ALLOCATOR_C=allocator_source()+r'''
typedef uint64_t (*CF)(void*,uint64_t);
uint64_t context_json_fault(void *fn,void *source,uint64_t length,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t result=((CF)fn)(source,length);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;
 return result;
}
'''

def allocation_probe():
 lib=load_module('services/context_json');fault=C.CDLL(None).context_json_fault
 fault.argtypes=[C.c_void_p,C.c_void_p,C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fault.restype=C.c_uint64
 entry=C.cast(lib.pc_context_json_validate,C.c_void_p);paths=faults=maximum_live=maximum_requests=0
 samples=[b'{}',b'{"messages":[]}',b'{"unknown":"secret","messages":[]}',b'null',b'{"messages":null}',
  b'{"messages":[{"role":"assistant","content":[{"type":"bedrock_redacted","data":[0,255,128]}]}]}',
  b'{"messages":[{"role":"user","content":[{"type":"thinking","text":"secret","signature":null}]}]}',
  b'{"messages":}',b'1e9999',b'['*128+b'0'+b']'*128,
  b'['+b','.join([b'null']*(MAX//48))+b']',directed()[-2]]
 for raw in samples:
  source=Buffer(raw);stats=(C.c_uint64*6)()
  result=fault(entry,source.ptr,source.size,0,stats);requests=stats[0];paths+=1
  maximum_requests=max(maximum_requests,requests);maximum_live=max(maximum_live,stats[5])
  assert stats[1]==stats[2] and stats[3]==stats[4]==0,(result,list(stats))
  assert source.bytes()==raw;source.assert_canaries()
  for fail in range(1,requests+1):
   result=fault(entry,source.ptr,source.size,fail,stats);faults+=1
   assert result in (ALLOC,FOREST_ALLOC,CONTEXT_ALLOC),(raw[:40],fail,hex(result))
   if fail==1:assert result==ALLOC
   assert stats[0]>=fail and stats[1]==stats[2] and stats[3]==stats[4]==0,(fail,list(stats))
   assert source.bytes()==raw;source.assert_canaries()
 for pointer,length,status in [(C.c_void_p(1),MAX+1,1),(None,1,2),(C.c_void_p((1<<64)-8),16,3)]:
  stats=(C.c_uint64*6)();result=fault(entry,pointer,length,1,stats);paths+=1
  assert result==status<<32 and list(stats)==[0]*6,(result,list(stats))
 print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults,live_owners=0,dirty_frees=0,
  maximum_live=maximum_live,maximum_requests=maximum_requests)),flush=True)

if __name__=='__main__':
 if len(sys.argv)==2 and sys.argv[1]=='--allocation-probe':allocation_probe()
 elif len(sys.argv)==3 and sys.argv[1]=='--record-original':record(Path(sys.argv[2]))
 else:unittest.main()
