"""Exact locked-serde Value bytes, iterative depth and atomic native ownership."""
from __future__ import annotations
import ast,ctypes as C,hashlib,json,os,random,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
import build_value_json_oracle as original
from value_json_cases import groups,observations,input_digest,output_update
from value_forest_fixture import Forest,mutate,reference,ROW,NONE,MAX
HERE=Path(__file__).resolve().parent
BAD_FOREST,BAD_INDEX,SMALL,ALLOC,LIMIT=range(0x80000a01,0x80000a06)
FILL=0xa5
def wire(value):
 f=Forest();f.add(value);return f.wire()
def controls():
 f=json.loads((HERE/'data/value_json_original.json').read_text());r=f['receipt']
 if (f['schema']!='pipecat.hia.value-json-fixture.v1' or r['schema']!=original.SCHEMA
  or r['lock_sha256']!=original.digest(original.LOCK) or r['bridge_sha256']!=original.digest(original.BRIDGE)
  or r['builder_sha256']!=original.digest(original.__file__) or r['cases_sha256']!=original.digest(HERE/'value_json_cases.py')
  or r['forest_builder_sha256']!=original.digest(HERE/'value_forest_fixture.py')
  or r['rust_release']!=original.RELEASE or r['production_dependency'] is not False):raise AssertionError('original Value serialization identity changed')
 pins=original.locked()
 for d in r['dependencies']:
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise AssertionError('original dependency changed')
 number=json.loads((HERE/'data/json_number_format_original.json').read_text())['receipt']
 if r['compiled_original_sources']!=number['compiled_original_sources']:raise AssertionError('different original serde/zmij source bytes')
 return f
class ValueJsonTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('protocol/value_json');cls.fixture=controls()
  p=os.environ.get('PIPECAT_VALUE_JSON_ORACLE');cls.oracle=original.load(p) if p else None
  cls.retained=cls.live=0
 @classmethod
 def tearDownClass(cls):print(json.dumps(dict(value_json_retained=cls.retained,live_original_calls=cls.live,live_original=bool(cls.oracle))),flush=True)
 def execute(self,nodes,pool,index=0,capacity=None,expected=None):
  n,p=Buffer(nodes),Buffer(pool)
  size=self.lib.pc_value_json_size(n.ptr,n.size,p.ptr,p.size,index)
  cap=capacity if capacity is not None else (min(MAX,size+19) if size<=MAX else 31)
  o=Buffer(cap,fill=FILL)
  result=self.lib.pc_value_json_write(n.ptr,n.size,p.ptr,p.size,index,o.ptr,o.size)
  want=size if size>MAX or cap>=size else SMALL
  self.assertEqual(result,want,(size,cap,result))
  if expected is not None:self.assertEqual(result,expected)
  data=o.bytes()[:result] if result<=MAX else b''
  self.assertEqual(o.bytes()[len(data):],bytes([FILL])*(cap-len(data)))
  for x in [n,p,o]:x.assert_canaries()
  self.assertEqual(n.bytes(),nodes);self.assertEqual(p.bytes(),pool)
  return result,data
 def test_01_all_original_serialization_transcripts_and_live_calls(self):
  for (name,rows),expected in zip(groups(),self.fixture['groups'],strict=True):
   self.assertEqual(name,expected['name']);self.assertEqual(len(rows),expected['cases']);self.assertEqual(input_digest(rows),expected['input_sha256'])
   h=hashlib.sha256();calls=limited=0
   for label,nodes,pool,index in observations(rows):
    result,data=self.execute(nodes,pool,index)
    if self.oracle:
     nbuf=C.create_string_buffer(nodes);pbuf=C.create_string_buffer(pool);out=(C.c_uint8*(len(data)+19))();C.memset(out,FILL,len(out))
     length=self.oracle.oracle_value_json(nbuf,len(nodes),pbuf,len(pool),index,out,len(out));type(self).live+=1
     original_result=LIMIT if length>MAX else length
     self.assertEqual(result,original_result,(name,label,index))
     if length<=MAX:self.assertEqual(data,bytes(out[:length]));self.assertEqual(bytes(out[length:]),bytes([FILL])*19)
    output_update(h,result,data);calls+=1;limited+=int(result==LIMIT);type(self).retained+=1
   self.assertEqual(calls,expected['calls']);self.assertEqual(limited,expected['limited']);self.assertEqual(h.hexdigest(),expected['output_sha256'])
 def test_02_independent_strings_integer_values_and_subtree_selection(self):
  rng=random.Random(0x535452494e4753)
  values=[None,False,True,0,-(1<<63),(1<<64)-1,[],{},{"\ue000":1,"\U00010000":2,"\uffff":3}]
  for _ in range(384):
   s=''.join(chr(rng.choice([rng.randrange(0xd800),rng.randrange(0xe000,0x110000)])) for _ in range(rng.randrange(40)))
   values.append({s:[rng.randrange(-(1<<63),1<<64),s,False,None]})
  f=Forest();indexes=[f.add(x) for x in values];nodes,pool=f.wire()
  for index,value in zip(indexes,values):
   result,data=self.execute(nodes,pool,index)
   self.assertEqual(data,json.dumps(value,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode())
  altered=mutate(nodes,len(f.rows)-1,9,1);self.execute(altered,pool,0,expected=BAD_FOREST)
 def test_03_maximum_iterative_nesting_and_selected_leaf(self):
  count=MAX//ROW;depth=count-1
  rows=[struct.pack('<8I2Q',6,NONE if i==0 else i-1,count,1,0,0,0,0,0,0) for i in range(depth)]
  rows.append(struct.pack('<8I2Q',0,depth-1,count,0,0,0,0,0,0,0))
  nodes=b''.join(rows)
  result,data=self.execute(nodes,b'')
  self.assertEqual(data,b'['*depth+b'null'+b']'*depth)
  self.execute(nodes,b'',depth,expected=4)
  self.execute(nodes,b'',depth+1,expected=BAD_INDEX)
 def test_04_validation_index_precedence_and_mutation_atomicity(self):
  nodes,pool=wire({"a":[1,{"b":-0.0}],"c":"é中"})
  self.execute(nodes,pool,len(nodes)//ROW,expected=BAD_INDEX)
  self.execute(b'',b'\xff',0,expected=BAD_INDEX)
  self.execute(nodes+b'x',pool,0xffffffff,expected=BAD_FOREST)
  rng=random.Random(0x564a4d5554)
  for _ in range(256):
   altered=bytearray(nodes);at=rng.randrange(len(altered));altered[at]^=1<<rng.randrange(8)
   if not reference(bytes(altered),pool):self.execute(bytes(altered),pool,0,expected=BAD_FOREST)
  for x in [float('inf'),float('-inf'),float('nan')]:
   n,p=wire(0.0);self.execute(mutate(n,0,8,struct.unpack('<Q',struct.pack('<d',x))[0]),p,expected=BAD_FOREST)
 def test_05_every_short_capacity_and_output_profile(self):
  for value in [None,True,0,-(1<<63),(1<<64)-1,-0.0,1e-5,1e23,'\x00"\\\n中',[],{},[1,{"a":[2,3]}]]:
   nodes,pool=wire(value);length,data=self.execute(nodes,pool)
   for capacity in range(length):self.execute(nodes,pool,capacity=capacity,expected=SMALL)
   self.assertEqual(self.execute(nodes,pool,capacity=length),(length,data))
  self.execute(*wire('x'*(MAX-2)),capacity=MAX,expected=MAX)
  self.execute(*wire('x'*(MAX-1)),capacity=0,expected=LIMIT)
  self.execute(*wire('\x00'*(MAX//6+1)),capacity=0,expected=LIMIT)
 def test_06_all_foreign_ranges_mutable_alias_and_readonly_alias(self):
  nodes,pool=wire("x");n,p,o=Buffer(nodes),Buffer(pool),Buffer(32,fill=FILL)
  base=[n.ptr,n.size,p.ptr,p.size,0,o.ptr,o.size]
  for position in [0,2,5]:
   for pointer,length,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(0),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    args=base.copy();args[position]=pointer;args[position+1]=length
    result=self.lib.pc_value_json_write(*args);self.assertEqual(result,status<<32);self.assertEqual(o.bytes(),bytes([FILL])*o.size)
    if position!=5:self.assertEqual(self.lib.pc_value_json_size(*args[:5]),status<<32)
  for a in [n,p]:
   args=base.copy();args[5],args[6]=a.ptr,a.size
   self.assertEqual(self.lib.pc_value_json_write(*args),4<<32)
  raw,_=wire(None);shared=Buffer(raw)
  self.assertEqual(self.lib.pc_value_json_size(shared.ptr,shared.size,shared.ptr,shared.size,0),4)
  self.assertEqual(self.lib.pc_value_json_write(shared.ptr,shared.size,shared.ptr,shared.size,0,o.ptr,o.size),4)
  self.assertEqual(o.bytes()[:4],b'null')
  for a in [n,p,o,shared]:a.assert_canaries()
 def test_07_unaligned_rows_pool_and_output(self):
  nodes,pool=wire({"a":"é中😀","b":[-0.0,1e23]});_,expected=self.execute(nodes,pool)
  for offset in range(1,8):
   n,p=Buffer(b'\xa5'*offset+nodes),Buffer(b'\xa5'*offset+pool);o=Buffer(len(expected)+offset+19,fill=FILL)
   ptr=lambda b:C.c_void_p(b.ptr.value+offset)
   r=self.lib.pc_value_json_write(ptr(n),len(nodes),ptr(p),len(pool),0,ptr(o),len(expected)+19)
   self.assertEqual(r,len(expected));self.assertEqual(o.bytes(),bytes([FILL])*offset+expected+bytes([FILL])*19)
   for b in [n,p,o]:b.assert_canaries()
 def test_08_native_receipt_and_deterministic_generation(self):
  claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for k in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[k])
  subprocess.run([sys.executable,'-B',str(HIA_ROOT/'protocol/generate_value_json.py'),'--check'],check=True,capture_output=True,text=True)
 def test_09_one_owner_allocation_failure_and_erasure(self):
  cc=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(cc)
  with tempfile.TemporaryDirectory(prefix='value-json-alloc-') as td:
   source=Path(td)/'alloc.c';library=Path(td)/'alloc.so';source.write_text(ALLOCATOR_C)
   subprocess.run([cc,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   r=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=60)
   self.assertEqual(r.returncode,0,r.stderr or r.stdout);result=json.loads(r.stdout);self.assertEqual(result['status'],'PASS');self.assertGreaterEqual(result['fault_cases'],16)
def shared_allocator():
 for node in ast.parse((HERE/'test_aws_sigv4_native.py').read_text()).body:
  if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='ALLOCATOR_C' for t in node.targets):return ast.literal_eval(node.value).split('typedef uint64_t (*F4)')[0]
 raise ValueError('test allocator missing')
ALLOCATOR_C=shared_allocator()+r'''
typedef uint64_t (*FW)(void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t);
typedef uint64_t (*FS)(void*,uint64_t,void*,uint64_t,uint32_t);
uint64_t value_json_fault(void *fn,const uint64_t *a,uint64_t size,uint64_t fail,uint64_t *stats) {
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t r=size?((FS)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4]):
 ((FW)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(void*)(uintptr_t)a[5],a[6]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return r;
}
'''
def allocation_probe():
 lib=load_module('protocol/value_json');fn=C.CDLL(None).value_json_fault
 fn.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fn.restype=C.c_uint64
 samples=[wire(v) for v in [None,False,True,1,-(1<<63),-0.0,5e-324,{"a":[1e23,"\x00"]},[],{},"x"*(MAX-1)]]
 samples+=[(b'',b''),(b'bad',b'')]
 faults=paths=0
 for nodes,pool in samples:
  for size in [False,True]:
   for capacity in ([0,128] if not size else [0]):
    entry=lib.pc_value_json_size if size else lib.pc_value_json_write
    def call(fail):
     n,p,o=Buffer(nodes),Buffer(pool),Buffer(capacity,fill=FILL)
     a=(C.c_uint64*7)(n.ptr.value or 0,n.size,p.ptr.value or 0,p.size,0,o.ptr.value or 0,o.size);stats=(C.c_uint64*6)()
     result=fn(C.cast(entry,C.c_void_p),a,int(size),fail,stats)
     assert stats[1]==stats[2] and stats[3]==stats[4]==0,(result,list(stats))
     assert n.bytes()==nodes and p.bytes()==pool
     if fail:assert result==ALLOC
     if size or result>MAX:assert o.bytes()==bytes([FILL])*capacity
     for b in [n,p,o]:b.assert_canaries()
     return result,list(stats)
    result,stats=call(0);paths+=1
    assert stats[0]==(1 if nodes and len(nodes)%ROW==0 else 0),(result,stats)
    for fail in range(1,stats[0]+1):call(fail);faults+=1
 print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults,live_owners=0,dirty_frees=0)))
if __name__=='__main__':
 if sys.argv[1:]==['--allocation-probe']:allocation_probe()
 else:unittest.main()
