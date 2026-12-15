"""Execute JSON materialization, canonical ownership and original serde controls."""
from __future__ import annotations
import ast,base64,copy,ctypes as C,gzip,hashlib,json,os,random,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
from value_forest_fixture import Forest,reference
from json_forest_cases import cases,input_digest,MAX,quote
import build_json_forest_oracle as original
HERE=Path(__file__).resolve().parent
SMALL,ALLOC,LIMIT=0x80000b01,0x80000b02,0x80000b03
ADMISSION={0x80000001,0x80000003,0x80000004}
FILL=0xa5
def fixture():
 value=json.loads(gzip.decompress((HERE/'data/json_forest_original.json.gz').read_bytes()))
 original.validate_fixture(value)
 baseline=json.loads((HERE/'data/value_json_original.json').read_text())['receipt']['compiled_original_sources']
 if value['receipt']['compiled_original_sources']!=baseline:raise AssertionError('different original serde/zmij sources')
 return value
class SequentialPool:
 def __init__(self):self.data=bytearray()
 def add(self,text):
  raw=text.encode() if isinstance(text,str) else bytes(text)
  if not raw:return 0,0
  at=len(self.data);self.data.extend(raw);return at,len(raw)
def independent(value):
 f=Forest(SequentialPool());f.add(value);return f.wire()
class JsonForestTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('protocol/json_forest');cls.validator=load_module('protocol/value_forest');cls.serializer=load_module('protocol/value_json');cls.fixture=fixture()
  path=os.environ.get('PIPECAT_JSON_FOREST_ORACLE');cls.oracle=original.load(path) if path else None;cls.retained=cls.live=cls.calls=cls.roundtrips=0
 @classmethod
 def tearDownClass(cls):print(json.dumps(dict(json_forest_retained=cls.retained,live_original_calls=cls.live,native_calls=cls.calls,canonical_roundtrips=cls.roundtrips)),flush=True)
 def execute(self,raw,capacities=None,expected=None):
  source=Buffer(raw);sizing=Buffer(32,fill=FILL)
  size_status=self.lib.pc_json_forest_size(source.ptr,source.size,sizing.ptr,sizing.size);type(self).calls+=1
  sizes=struct.unpack('<4I',sizing.bytes()[:16]) if size_status==0 else None
  self.assertEqual(sizing.bytes()[16:] if sizes else sizing.bytes(),b'\xa5'*(16 if sizes else 32))
  if capacities is None:capacities=(min(MAX,sizes[1]+19),min(MAX,sizes[2]+19),35) if sizes else (83,79,35)
  n,p,m=[Buffer(n,fill=FILL) for n in capacities]
  status=self.lib.pc_json_forest_parse(source.ptr,source.size,n.ptr,n.size,p.ptr,p.size,m.ptr,m.size);type(self).calls+=1
  if expected is not None:self.assertEqual(status,expected,(raw[:200],capacities))
  if size_status:self.assertEqual(status,size_status)
  elif any(capacity<needed for capacity,needed in zip(capacities,[sizes[1],sizes[2],16])):self.assertEqual(status,SMALL)
  else:self.assertEqual(status,0)
  if status:
   for b in [n,p,m]:self.assertEqual(b.bytes(),b'\xa5'*b.size)
   result=(status,b'',b'',b'')
  else:
   self.assertEqual(m.bytes()[:16],sizing.bytes()[:16]);nodebytes=n.bytes()[:sizes[1]];pool=p.bytes()[:sizes[2]]
   for b,used in [(n,sizes[1]),(p,sizes[2]),(m,16)]:self.assertEqual(b.bytes()[used:],b'\xa5'*(b.size-used))
   self.assertTrue(reference(nodebytes,pool));nn,pp=Buffer(nodebytes),Buffer(pool)
   self.assertEqual(self.validator.pc_value_forest_validate(nn.ptr,nn.size,pp.ptr,pp.size),0)
   nn.assert_canaries();pp.assert_canaries();result=(0,nodebytes,pool,m.bytes()[:16])
  self.assertEqual(source.bytes(),raw)
  for b in [source,sizing,n,p,m]:b.assert_canaries()
  if self.oracle:
   on,op,om=[Buffer(n,fill=FILL) for n in capacities]
   actual=self.oracle.oracle_json_forest(source.ptr,source.size,on.ptr,on.size,op.ptr,op.size,om.ptr,om.size,1);type(self).live+=1
   # Competing invalid syntax/range errors have no cross-parser priority claim.
   if actual in ADMISSION:self.assertIn(status,ADMISSION)
   else:self.assertEqual(status,actual,(raw[:200],capacities))
   if actual==0:self.assertEqual((n.bytes(),p.bytes(),m.bytes()),(on.bytes(),op.bytes(),om.bytes()))
   for b in [on,op,om]:b.assert_canaries()
  return result
 def test_01_all_original_observations_and_native_serialization(self):
  rows=cases();self.assertEqual(input_digest(rows),self.fixture['cases_sha256']);observed=self.fixture['observations'];self.assertEqual(len(rows),len(observed))
  for (label,raw,exact),want in zip(rows,observed,strict=True):
   self.assertEqual((label,hashlib.sha256(raw).hexdigest(),exact),(want['label'],want['source_sha256'],want['exact_error_class']))
   result=self.execute(raw);status,nodes,pool,meta=result
   if not exact and want['status'] in ADMISSION:self.assertIn(status,ADMISSION,label)
   else:self.assertEqual(status,want['status'],label)
   type(self).retained+=1
   if status==0:
    self.assertEqual((nodes,pool,meta),tuple(base64.b64decode(want[key],validate=True) for key in ['nodes','strings','metadata']),label)
    n,p=Buffer(nodes),Buffer(pool);expected=base64.b64decode(want['normalized'],validate=True)
    size=self.serializer.pc_value_json_size(n.ptr,n.size,p.ptr,p.size,0);self.assertEqual(size,len(expected),label)
    out=Buffer(min(MAX,len(expected)+19),fill=FILL)
    self.assertEqual(self.serializer.pc_value_json_write(n.ptr,n.size,p.ptr,p.size,0,out.ptr,out.size),len(expected),label)
    self.assertEqual(out.bytes()[:len(expected)],expected,label);self.assertEqual(out.bytes()[len(expected):],b'\xa5'*(out.size-len(expected)))
    type(self).roundtrips+=1
    for b in [n,p,out]:b.assert_canaries()
 def test_02_independent_python_values_and_decoded_key_order(self):
  rng=random.Random(0x4a46494e444550)
  for i in range(256):
   keys=[''.join(rng.choice(['a','é','😀','\x00','"','\\']) for _ in range(rng.randrange(1,12))) for _ in range(8)]
   value={k:[rng.randrange(-(1<<63),1<<64),None,False,k,{'a':True}] for k in keys}
   raw=json.dumps(value,ensure_ascii=bool(i%2),separators=(',',':')).encode();status,nodes,pool,meta=self.execute(raw)
   self.assertEqual(status,0);self.assertEqual((nodes,pool),independent(value))
  raw=b'{"z":{"a":0},"a":{"z":1},"\\u007a":["a"],"a":null}'
  self.assertEqual(self.execute(raw)[1:3],independent({'a':None,'z':['a']}))
 def test_03_every_short_capacity_and_failure_atomicity(self):
  for raw in [b'null',b'-0',b'"hello"',b'{"z":[true,null],"a":"\\u00e9"}']:
   status,nodes,pool,meta=self.execute(raw);self.assertEqual(status,0)
   caps=[len(nodes),len(pool),16]
   for position,size in enumerate(caps):
    for short in range(size):
     c=list(caps);c[position]=short;self.execute(raw,tuple(c),SMALL)
   self.assertEqual(self.execute(raw,tuple(caps))[1:3],(nodes,pool))
  for raw,status in [(b'{"a":0,}',0x80000001),(b'1e9999',0x80000004),(b'['*128+b'0'+b']'*128,0x80000003)]:self.execute(raw,(0,0,0),status)
 def test_04_profile_admission_before_publication(self):
  token_over=b'['+b','.join([b'0']*32768)+b']'
  self.execute(token_over,expected=LIMIT);self.execute(token_over+b'x',expected=0x80000001)
  self.execute(b'['+b','.join([b'null']*21845)+b']',expected=LIMIT)
  self.execute(b'"'+b'x'*(MAX-2)+b'"',capacities=(48,MAX-2,16),expected=0)
  self.execute(b'{"shadow":1e9999,"shadow":0}',expected=0x80000004)
 def test_05_foreign_extent_null_wrap_and_all_alias_pairs(self):
  buffers=[Buffer(b'{"x":1}'),Buffer(256,fill=FILL),Buffer(32,fill=FILL),Buffer(32,fill=FILL)]
  args=[x for b in buffers for x in [b.ptr,b.size]]
  for position in [0,2,4,6]:
   for pointer,size,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    changed=list(args);changed[position:position+2]=[pointer,size]
    self.assertEqual(self.lib.pc_json_forest_parse(*changed),status<<32)
  for first in range(4):
   for second in range(first+1,4):
    changed=list(args);changed[second*2:second*2+2]=[buffers[first].ptr,buffers[first].size]
    self.assertEqual(self.lib.pc_json_forest_parse(*changed),4<<32)
  for position in [0,2]:
   for pointer,size,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    changed=[buffers[0].ptr,buffers[0].size,buffers[3].ptr,buffers[3].size];changed[position:position+2]=[pointer,size]
    self.assertEqual(self.lib.pc_json_forest_size(*changed),status<<32)
  self.assertEqual(self.lib.pc_json_forest_size(buffers[0].ptr,buffers[0].size,buffers[0].ptr,buffers[0].size),4<<32)
  for b in buffers[1:]:self.assertEqual(b.bytes(),b'\xa5'*b.size)
  for b in buffers:b.assert_canaries()
 def test_06_unaligned_outputs_and_exact_zero_string_extent(self):
  raw=b'{"z":1,"a":["\\u00e9",true]}';status,nodes,pool,meta=self.execute(raw)
  for offset in range(1,8):
   s=Buffer(b'\xa5'*offset+raw);n=Buffer(offset+len(nodes)+19,fill=FILL);p=Buffer(offset+len(pool)+19,fill=FILL);m=Buffer(offset+35,fill=FILL)
   ptr=lambda b:C.c_void_p(b.ptr.value+offset)
   r=self.lib.pc_json_forest_parse(ptr(s),len(raw),ptr(n),n.size-offset,ptr(p),p.size-offset,ptr(m),m.size-offset)
   self.assertEqual(r,0)
   for b,want in [(n,nodes),(p,pool),(m,meta)]:self.assertEqual(b.bytes(),b'\xa5'*offset+want+b'\xa5'*(b.size-offset-len(want)))
   for b in [s,n,p,m]:b.assert_canaries()
  s,n,m=Buffer(b'[null,0,{}]'),Buffer(192,fill=FILL),Buffer(16,fill=FILL)
  self.assertEqual(self.lib.pc_json_forest_parse(s.ptr,s.size,n.ptr,n.size,None,0,m.ptr,m.size),0)
  self.assertEqual(struct.unpack('<4I',m.bytes()),(4,192,0,4))
 def test_07_native_receipt_and_deterministic_generator(self):
  claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for key in ['fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used']:self.assertFalse(claims[key])
  subprocess.run([sys.executable,'-B',str(HIA_ROOT/'protocol/generate_json_forest.py'),'--check'],check=True,capture_output=True,text=True)
 def test_08_every_allocation_failure_erases_all_private_owners(self):
  cc=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(cc)
  with tempfile.TemporaryDirectory(prefix='json-forest-alloc-') as td:
   source=Path(td)/'alloc.c';library=Path(td)/'alloc.so';source.write_text(ALLOCATOR_C)
   subprocess.run([cc,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   r=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=90)
   self.assertEqual(r.returncode,0,r.stderr or r.stdout);result=json.loads(r.stdout);self.assertEqual(result['status'],'PASS');self.assertGreaterEqual(result['fault_cases'],160)
 def test_09_observation_receipt_rejects_mutated_outputs(self):
  index=next(i for i,row in enumerate(self.fixture['observations']) if row['status']==0)
  for field in ['metadata','nodes','strings','normalized']:
   changed=copy.deepcopy(self.fixture);row=changed['observations'][index]
   row[field]=base64.b64encode(base64.b64decode(row[field],validate=True)+b'\x00').decode()
   with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)
  changed=copy.deepcopy(self.fixture);changed['observations'][index]['status']=0x80000001
  with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)
  for field in ['original_forest_calls','original_parse_calls','original_serialization_calls']:
   changed=copy.deepcopy(self.fixture);changed[field]+=1
   with self.assertRaisesRegex(ValueError,'call count changed'):original.validate_fixture(changed)
  changed=copy.deepcopy(self.fixture);changed['receipt']['execution']['observations_sha256']='0'*64
  with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)

def allocator_source():
 for node in ast.parse((HERE/'test_aws_sigv4_native.py').read_text()).body:
  if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='ALLOCATOR_C' for t in node.targets):return ast.literal_eval(node.value).split('typedef uint64_t (*F4)')[0]
 raise ValueError('shared test allocator missing')
ALLOCATOR_C=allocator_source()+r'''
typedef uint64_t (*PF)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*SF)(void*,uint64_t,void*,uint64_t);
uint64_t json_forest_fault(void *fn,const uint64_t *a,uint64_t sizing,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t result=sizing?((SF)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[6],a[7]):
 ((PF)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''
def allocation_probe():
 lib=load_module('protocol/json_forest');fault=C.CDLL(None).json_forest_fault
 fault.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fault.restype=C.c_uint64
 paths=faults=0
 for raw in [b'null',b'1.5',b'"secret"',b'{"x":[1,2],"\\u0078":{"s":"secret","n":-0}}',b'[true,false,null]',b'[]',b'{}',b'{"bad":}',b'1e9999',b'['+b','.join([b'null']*(MAX//48))+b']',b'['+b','.join([b'0']*32768)+b']']:
  for sizing in [False,True]:
   for small in [False,True]:
    source=Buffer(raw);n=Buffer(1 if small else 4096,fill=FILL);p=Buffer(4096,fill=FILL);m=Buffer(16,fill=FILL)
    args=(C.c_uint64*8)(source.ptr.value,source.size,n.ptr.value,n.size,p.ptr.value,p.size,m.ptr.value,m.size);stats=(C.c_uint64*6)()
    fn=C.cast(lib.pc_json_forest_size if sizing else lib.pc_json_forest_parse,C.c_void_p)
    before=[x.bytes() for x in [n,p,m]];result=fault(fn,args,int(sizing),0,stats);requests=stats[0];paths+=1
    assert stats[1]==stats[2] and stats[3]==stats[4]==0,(raw,result,list(stats))
    if result:assert [x.bytes() for x in [n,p,m]]==before
    for fail in range(1,requests+1):
     for x in [n,p,m]:C.memset(x.ptr,FILL,x.size)
     failed=fault(fn,args,int(sizing),fail,stats);faults+=1
     assert failed==ALLOC,(raw,sizing,fail,hex(failed))
     assert [x.bytes() for x in [n,p,m]]==before,(raw,sizing,fail)
     assert stats[1]==stats[2] and stats[3]==stats[4]==0,(raw,sizing,fail,list(stats))
     assert source.bytes()==raw
     for x in [source,n,p,m]:x.assert_canaries()
 print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults)),flush=True)
if __name__=='__main__':
 if len(sys.argv)==2 and sys.argv[1]=='--allocation-probe':allocation_probe()
 else:unittest.main()
