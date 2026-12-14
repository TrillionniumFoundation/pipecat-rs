"""Byte-exact locked-serde Number serialization and atomic native ownership."""
from __future__ import annotations
import ast,ctypes as C,hashlib,json,math,os,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
import build_json_number_format_oracle as original
from json_number_format_cases import groups,input_digest,output_update
HERE=Path(__file__).resolve().parent
BAD_TAG,BAD_VALUE,SMALL,ALLOC=range(0x80000801,0x80000805)
MAX=(1<<64)-1
FILL=0xa5
def controls():
 f=json.loads((HERE/'data/json_number_format_original.json').read_text());r=f['receipt'];data=json.loads((HIA_ROOT/'protocol/data/json_number_format_zmij.json').read_text())
 if (f['schema']!='pipecat.hia.json-number-format-fixture.v1' or r['schema']!=original.SCHEMA or r['lock_sha256']!=original.digest(original.LOCK) or r['bridge_sha256']!=original.digest(original.BRIDGE) or r['builder_sha256']!=original.digest(original.__file__) or r['cases_sha256']!=original.digest(HERE/'json_number_format_cases.py') or r['rust_release']!='1.98.0' or r['production_dependency'] is not False):raise AssertionError('original serializer provenance changed')
 pins=original.locked()
 for d in r['dependencies']:
  if pins.get((d['name'],d['version']))!=(d.get('source'),d.get('checksum')):raise AssertionError('original serializer dependency changed')
 zmij=next(s for s in r['compiled_original_sources'] if s['name']=='zmij')
 if zmij['version']!='1.0.23' or zmij['files']['src/lib.rs']!=data['upstream']['source_sha256'] or zmij['crate_checksum']!=data['upstream']['checksum']:raise AssertionError('format algorithm source changed')
 if original.digest(HIA_ROOT/'licenses/zmij-MIT.txt')!=data['upstream']['license_sha256']:raise AssertionError('upstream license changed')
 return f
def python_format(bits):
 x=struct.unpack('<d',struct.pack('<Q',bits))[0]
 if not math.isfinite(x):return b'null'
 sign='-' if bits>>63 else ''
 if x==0:return (sign+'0.0').encode()
 text=repr(abs(x)).lower();mantissa,exponent=text.split('e') if 'e' in text else (text,'0')
 whole,_,fraction=mantissa.partition('.');number=int(whole+fraction);power=int(exponent)-len(fraction)
 while number%10==0:number//=10;power+=1
 digits=str(number);e=power+len(digits)-1
 if -5<=e<=15:
  if power>=0:text=digits+'0'*power+'.0'
  elif e>=0:text=digits[:e+1]+'.'+digits[e+1:]
  else:text='0.'+'0'*(-e-1)+digits
 else:text=digits[0]+('.'+digits[1:] if len(digits)>1 else '')+'e'+('+' if e>=0 else '-')+str(abs(e))
 return (sign+text).encode()

class JsonNumberFormatNativeTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('protocol/json_number_format');cls.fixture=controls();p=os.environ.get('PIPECAT_JSON_NUMBER_FORMAT_ORACLE');cls.oracle=original.load(p) if p else None;cls.paired=cls.retained=cls.roundtrips=0
 @classmethod
 def tearDownClass(cls):print(json.dumps(dict(json_number_format_retained_calls=cls.retained,live_original_calls=cls.paired,python_roundtrips=cls.roundtrips,live_original=cls.oracle is not None)),flush=True)
 def invoke(self,tag,bits,capacity=32):
  b=Buffer(capacity,fill=FILL);fn=self.lib.pc_json_f64_format if tag==0 else self.lib.pc_json_number_format
  status=fn(bits,b.ptr,b.size) if tag==0 else fn(tag,bits,b.ptr,b.size)
  self.assertEqual(status>>32,0);used=status if status<0x80000000 else 0
  self.assertLessEqual(used,capacity);out=b.bytes()[:used];self.assertEqual(b.bytes()[used:],bytes([FILL])*(capacity-used));b.assert_canaries()
  if self.oracle:
   c=Buffer(capacity,fill=FILL);expected=self.oracle.oracle_json_number_format(tag,bits,c.ptr,c.size);self.assertEqual(status,expected,(tag,hex(bits)));self.assertEqual(b.bytes(),c.bytes(),(tag,hex(bits)));c.assert_canaries();type(self).paired+=1
  return status,out
 def test_01_complete_locked_original_transcript_digests(self):
  expected=self.fixture['groups'];self.assertEqual(len(expected),len(list(groups())))
  for (name,rows),control in zip(groups(),expected):
   self.assertEqual((name,len(rows),input_digest(rows)),(control['name'],control['cases'],control['input_sha256']))
   h=hashlib.sha256()
   for tag,bits in rows:
    status,value=self.invoke(tag,bits);output_update(h,status,value);type(self).retained+=1
   self.assertEqual(h.hexdigest(),control['output_sha256'],name)
 def test_02_direct_original_examples_and_size_exports(self):
  for c in self.fixture['examples']:
   tag,bits=c['tag'],c['bits'];status,value=self.invoke(tag,bits);self.assertEqual((status,value),(c['status'],c['output'].encode()))
   size=self.lib.pc_json_f64_format_size(bits) if tag==0 else self.lib.pc_json_number_format_size(tag,bits);self.assertEqual(size,status)
 def test_03_independent_python_shortest_bytes_and_roundtrip(self):
  state=0x5ad4243871643ef1
  for _ in range(8192):
   state=(state*6364136223846793005+1442695040888963407)&MAX;status,value=self.invoke(0,state);self.assertEqual(value,python_format(state));self.assertEqual(status,len(value))
   if ((state>>52)&2047)!=2047:
    self.assertEqual(int.from_bytes(struct.pack('<d',float(value)),'little'),state);type(self).roundtrips+=1
 def test_04_all_exact_scaling_powers_and_integer_multiplication(self):
  for index in range(618):
   exponent=index-293;n,d=(10**exponent,1) if exponent>=0 else (1,10**-exponent);be=n.bit_length()-d.bit_length()
   if not (n>=d<<be if be>=0 else n<<-be>=d):be-=1
   shift=127-be;wanted=(n<<shift)//d if shift>=0 else n//(d<<-shift)
   actual=self.lib._jnf_pow10(index,0)<<64|self.lib._jnf_pow10(index,1);self.assertEqual(actual,wanted,index)
  state=1
  for _ in range(8192):
   a=state;state=(state*6364136223846793005+1442695040888963407)&MAX;b=state;c=(a^b)&MAX
   self.assertEqual(self.lib._jnf_mulhi(a,b),a*b>>64)
   self.assertEqual(self.lib._jnf_muladdhi(a,b,c),(a*b+c)>>64)
  for n in range(-1334*315653,2620*315653,100003):
   for shift in (0,1,16,20,32,63):self.assertEqual(self.lib._jnf_floor_pow2(n,shift),n>>shift)
 def test_05_capacity_error_precedence_and_unchanged_output(self):
  examples=[(0,0),(0,1),(0,1<<63),(0,0x7ff8000000000001),(0,0x7fefffffffffffff),(1,MAX),(2,1<<63),(3,0x3ff4000000000000)]
  for tag,bits in examples:
   needed,wanted=self.invoke(tag,bits)
   for capacity in range(needed+2):
    status,data=self.invoke(tag,bits,capacity);self.assertEqual((status,data),(SMALL,b'') if capacity<needed else (needed,wanted))
  for tag,bits,error in [(4,0,BAD_TAG),(2,0,BAD_VALUE),(2,(1<<63)-1,BAD_VALUE),(3,0x7ff0000000000000,BAD_VALUE)]:
   for capacity in (0,1,32):self.assertEqual(self.invoke(tag,bits,capacity),(error,b''))
  out=Buffer(32,fill=FILL);self.assertEqual(self.lib.pc_json_number_format(0,0,out.ptr,out.size),BAD_TAG);self.assertEqual(out.bytes(),bytes([FILL])*32)
 def test_06_foreign_extent_guards_and_unaligned_output(self):
  out=Buffer(40,fill=FILL)
  for primitive in (False,True):
   fn=self.lib.pc_json_f64_format if primitive else self.lib.pc_json_number_format;prefix=[0] if primitive else [1,0]
   for ptr,size,high in [(out.ptr,(1<<20)+1,1),(C.c_void_p(0),1,2),(C.c_void_p(MAX-7),16,3)]:self.assertEqual(fn(*prefix,ptr,size)>>32,high)
   self.assertEqual(out.bytes(),bytes([FILL])*40);self.assertEqual(fn(*prefix,C.c_void_p(0),0),SMALL)
   target=C.c_void_p(out.ptr.value+1);result=fn(*prefix,target,24);wanted=b'0.0' if primitive else b'0';self.assertEqual(result,len(wanted));self.assertEqual(out.bytes()[1:1+result],wanted);out.assert_canaries();C.memset(out.ptr,FILL,40)
 def test_07_direct_emission_and_deterministic_regeneration(self):
  claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for k in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[k])
  subprocess.run([sys.executable,'-B',str(HIA_ROOT/'protocol/generate_json_number_format.py'),'--check'],check=True,capture_output=True,text=True)
 def test_08_allocation_failure_clears_owners_and_preserves_output(self):
  cc=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(cc)
  with tempfile.TemporaryDirectory(prefix='json-number-format-allocation-') as td:
   d=Path(td);source=d/'allocator.c';library=d/'allocator.so';source.write_text(ALLOCATOR_C)
   subprocess.run([cc,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]));r=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=60)
   self.assertEqual(r.returncode,0,r.stderr or r.stdout);e=json.loads(r.stdout);self.assertEqual(e['status'],'PASS');self.assertEqual(e['dirty_frees'],0);self.assertEqual(e['live_owners'],0);self.assertGreaterEqual(e['fault_cases'],14)

def shared_allocator():
 for node in ast.parse((HERE/'test_aws_sigv4_native.py').read_text()).body:
  if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='ALLOCATOR_C' for t in node.targets):return ast.literal_eval(node.value).split('typedef uint64_t (*F4)')[0]
 raise ValueError('shared test allocator missing')
ALLOCATOR_C=shared_allocator()+r'''
typedef uint64_t (*FN)(uint32_t,uint64_t,void*,uint64_t);
typedef uint64_t (*FF)(uint64_t,void*,uint64_t);
typedef uint32_t (*NS)(uint32_t,uint64_t);
typedef uint32_t (*FS)(uint64_t);
uint64_t json_format_fault(void *fn,const uint64_t *a,uint64_t mode,uint64_t fail,uint64_t *stats) {
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;
 uint64_t r;
 if(mode==0)r=((FN)fn)((uint32_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3]);
 else if(mode==1)r=((FF)fn)(a[1],(void*)(uintptr_t)a[2],a[3]);
 else if(mode==2)r=((NS)fn)((uint32_t)a[0],a[1]);
 else r=((FS)fn)(a[1]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return r;
}
'''
def allocation_probe():
 lib=load_module('protocol/json_number_format');fn=C.CDLL(None).json_format_fault;fn.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fn.restype=C.c_uint64
 samples=[(0,0),(0,1),(0,0x7ff8000000000000),(0,0x8000000000000000),(1,MAX),(2,1<<63),(3,0x3ff4000000000000),(3,0x7ff0000000000000),(4,0),(2,0)]
 faults=paths=0
 for tag,bits in samples:
  for size in (False,True):
   for capacity in ((0,32) if not size else (32,)):
    name='pc_json_'+('f64' if tag==0 else 'number')+'_format'+('_size' if size else '');entry=getattr(lib,name);mode=(1 if tag==0 else 0)+(2 if size else 0)
    def call(fail):
     out=Buffer(capacity,fill=FILL);args=(C.c_uint64*4)(tag,bits,out.ptr.value or 0,out.size);stats=(C.c_uint64*6)();r=fn(C.cast(entry,C.c_void_p),args,mode,fail,stats)
     assert stats[1]==stats[2] and stats[3]==stats[4]==0,(name,tag,bits,r,list(stats));out.assert_canaries()
     if fail:assert r==ALLOC,(name,fail,r)
     if size or r>=0x80000000:assert out.bytes()==bytes([FILL])*capacity
     return r,list(stats)
    result,stats=call(0);paths+=1
    expected_requests=0 if tag==4 or (tag==2 and bits==0) or (tag==3 and bits==0x7ff0000000000000) else 1
    assert stats[0]==expected_requests,(name,tag,bits,stats)
    for fail in range(1,stats[0]+1):call(fail);faults+=1
 print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults,dirty_frees=0,live_owners=0)))
if __name__=='__main__':
 if sys.argv[1:]==['--allocation-probe']:allocation_probe()
 else:unittest.main()
