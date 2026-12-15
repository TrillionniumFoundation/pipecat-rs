"""Original full-crate Bedrock prepare versus composed native typed stages."""
from __future__ import annotations
import copy,ctypes as C,gzip,hashlib,json,os,random,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
from bedrock_body_cases import cases,wire,base,message,call,tool,file_part
from completion_request_value_cases import defaults
from context_fixture import wire as context_wire
from bedrock_settings_cases import pack as settings_wire,ERRORS as SETTING_ERRORS
from test_context_value_native import typed_value,allocator_source
import bedrock_body_build_oracle as original
HERE=Path(__file__).resolve().parent
MAX=1<<20
NONE=0xffffffff
BAD,SMALL,ALLOC,LIMIT,PROFILE=range(0x80001001,0x80001006)
ADAPTER_ERRORS=dict(zip(range(0x80001010,0x8000101d),[
 'unsupported provider feature: Bedrock file MIME type','invalid request: invalid Bedrock S3 URI',
 'invalid request: invalid Bedrock base64 content','invalid request: Bedrock media size limit',
 'unsupported provider feature: Bedrock image requires inline data URL','invalid request: invalid Bedrock image data URL',
 'unsupported provider feature: foreign provider reasoning history','unsupported provider feature: Bedrock content part',
 'invalid request: Bedrock tool result requires text or serialized object','invalid request: Bedrock media requires user role',
 'invalid request: system content must be text','invalid request: Bedrock requires at least one conversation message',
 'invalid request: unknown forced Bedrock tool']))
CONTEXT_ERRORS=dict(zip(range(0x80000b10,0x80000b21),['invalid request: '+s for s in [
 'invalid Bedrock reasoning role or signature','invalid Bedrock redacted content','Bedrock history exceeds limit',
 'ambiguous or incomplete Gemini text Part','unowned or duplicate Gemini tool bookmark','Gemini tool history exceeds nesting limit',
 'invalid Gemini history signature or role','Gemini history exceeds size limit','invalid or oversized thinking signature',
 'signed thinking history exceeds size limit','thinking and refusal parts require assistant role','input audio requires user role',
 'tool result requires tool_call_id','tool calls require assistant role','tool calls require id, name and object arguments',
 'duplicate tool call id','tools require unique names and object schemas']]))
FILL=b'\xa5'
def fixture(value=None):return original.validate_fixture(value if value is not None else json.loads(gzip.decompress((HERE/'data/bedrock_body_original.json.gz').read_bytes())))
def args(buffers):return [x for b in buffers for x in (b.ptr,b.size)]
def load(name):
 """Optional per-module local build selection; every artifact remains hash checked."""
 overrides=json.loads(os.environ.get('PIPECAT_BEDROCK_BODY_DEPENDENCIES','{}'));previous=os.environ.get('PIPECAT_HIA_BUILD_DIR')
 if name in overrides:os.environ['PIPECAT_HIA_BUILD_DIR']=overrides[name]
 try:return load_module(name)
 finally:
  if previous is None:os.environ.pop('PIPECAT_HIA_BUILD_DIR',None)
  else:os.environ['PIPECAT_HIA_BUILD_DIR']=previous
def complete_request(case):
 request=copy.deepcopy(case['request'])
 if 'settings' in request:
  complete=defaults()
  for key,value in request['settings'].items():
   if key=='base':complete['base'].update(value)
   else:complete[key]=value
  request['settings']=complete
 return request
def typed_inputs(case):
 """Large opaque byte payloads enter the already qualified typed CTX1 view."""
 d,cp,cn,cv=context_wire(case['request']['context']);fields,sn,sv=settings_wire(case)
 fields=bytearray(fields);nodebase=len(cn)//48;poolbase=len(cv);sn=bytearray(sn)
 for at in range(0,len(sn),48):
  tag,parent,end,count,so,sl,ko,kl,bits,reserved=struct.unpack_from('<8I2Q',sn,at)
  struct.pack_into('<8I2Q',sn,at,tag,NONE if parent==NONE else parent+nodebase,end+nodebase,count,
                   so+poolbase if sl else 0,sl,ko+poolbase if kl else 0,kl,bits,reserved)
 for at in [8,16,28,40]:
  start,length=struct.unpack_from('<2I',fields,at)
  if length:struct.pack_into('<I',fields,at,start+poolbase)
 for at in [112,116]:
  index,=struct.unpack_from('<I',fields,at)
  if index!=NONE:struct.pack_into('<I',fields,at,index+nodebase)
 return d,cp,cn+bytes(sn),cv+sv,bytes(fields)
class BedrockBodyTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load('services/bedrock_body');cls.settings=load('services/bedrock_settings');cls.context=load('services/context')
  cls.request=load('services/completion_request_value');cls.context_value=load('services/context_value')
  cls.json=load('protocol/json_forest');cls.serializer=load('protocol/value_json')
  cls.retained=cls.live=cls.native_calls=cls.typed_byte_inputs=0;cls.allocation=None
  path=os.environ.get('PIPECAT_BEDROCK_BODY_ORACLE');cls.oracle=original.load(path) if path else None
 @classmethod
 def tearDownClass(cls):print(json.dumps(dict(bedrock_body_retained=cls.retained,fresh_original_prepare_calls=cls.live,native_calls=cls.native_calls,opaque_byte_typed_inputs=cls.typed_byte_inputs,allocation=cls.allocation)),flush=True)
 def checked(self,name,lib,buffers,extra=()):
  before=[b.bytes() for b in buffers];result=getattr(lib,name)(*args(buffers),*extra);type(self).native_calls+=1
  for b,raw in zip(buffers,before):self.assertEqual(b.bytes(),raw);b.assert_canaries()
  return result
 def admitted(self,case):
  source=Buffer(wire(complete_request(case)));meta=Buffer(16,fill=0xa5)
  status=self.json.pc_json_forest_size(source.ptr,source.size,meta.ptr,meta.size);type(self).native_calls+=1
  if status==0x80000b03:
   data=typed_inputs(case);self.assertTrue(any(p.get('type')=='bedrock_redacted' and len(p['data'])>=65535
       for m in case['request']['context']['messages'] for p in (m.get('content') or []) if isinstance(p,dict)))
   type(self).typed_byte_inputs+=1;return data
  self.assertEqual(status,0);count,bytesn,bytesp,tokens=struct.unpack('<4I',meta.bytes());n,p=Buffer(bytesn),Buffer(bytesp)
  status=self.json.pc_json_forest_parse(source.ptr,source.size,n.ptr,n.size,p.ptr,p.size,meta.ptr,meta.size);type(self).native_calls+=1;self.assertEqual(status,0)
  self.assertEqual(source.bytes(),wire(complete_request(case)))
  fields,metadata=Buffer(128,fill=0xa5),Buffer(16,fill=0xa5)
  status=self.request.pc_completion_request_value_extract(n.ptr,n.size,p.ptr,p.size,0,fields.ptr,fields.size,metadata.ptr,metadata.size);type(self).native_calls+=1;self.assertEqual(status,0)
  version,root,dbytes,pbytes=struct.unpack('<4I',metadata.bytes());self.assertEqual(version,1)
  d,cp,cm=Buffer(dbytes),Buffer(pbytes),Buffer(32)
  status=self.context_value.pc_context_value_extract(n.ptr,n.size,p.ptr,p.size,root,d.ptr,d.size,cp.ptr,cp.size,cm.ptr,cm.size);type(self).native_calls+=1;self.assertEqual(status,0)
  raw=bytearray(fields.bytes())
  for key,flag,at,tag in [('request_temperature_bits',72,80,1),('settings_temperature_bits',76,88,2),('settings_top_p_bits',96,104,2)]:
   if key in case:struct.pack_into('<I',raw,flag,tag);struct.pack_into('<Q',raw,at,case[key])
  for b in [source,meta,n,p,fields,metadata,d,cp,cm]:b.assert_canaries()
  return d.bytes(),cp.bytes(),n.bytes(),p.bytes(),bytes(raw)
 def resolve(self,case):
  return self.resolve_inputs(self.admitted(case))
 def resolve_inputs(self,inputs):
  d,cp,n,p,fields=inputs;owned=list(map(Buffer,[d,cp,n,p]));status=self.checked('pc_context_validate',self.context,owned)
  if status:return None,dict(ok=False,error=CONTEXT_ERRORS.get(status,hex(status)))
  f,nv,pv=map(Buffer,[fields,n,p]);result=Buffer(64,fill=0xa5)
  status=self.settings.pc_bedrock_settings_resolve(f.ptr,f.size,nv.ptr,nv.size,pv.ptr,pv.size,result.ptr,result.size);type(self).native_calls+=1
  for b,raw in zip([f,nv,pv],[fields,n,p]):self.assertEqual(b.bytes(),raw);b.assert_canaries()
  result.assert_canaries()
  if status:self.assertEqual(result.bytes(),FILL*64);return None,dict(ok=False,error=SETTING_ERRORS.get(status,hex(status)))
  return (d,cp,n,p,result.bytes()),None
 def execute(self,buffers,streaming,capacities=None,metadata_capacity=47):
  owned=list(map(Buffer,buffers));meta=Buffer(metadata_capacity,fill=0xa5)
  status=self.lib.pc_bedrock_body_size(*args(owned),streaming,meta.ptr,meta.size);type(self).native_calls+=1
  if status:
   self.assertEqual(meta.bytes(),FILL*meta.size);result=None
   self.raw_call(buffers,streaming,True,(89,83,metadata_capacity),status)
  else:
   self.assertEqual(meta.bytes()[32:],FILL*(meta.size-32));m=struct.unpack('<8I',meta.bytes()[:32]);count,bytesn,bytesp,root,mo,ml,noop,mode=m
   self.assertEqual((count*48,root,mode),(bytesn,0,streaming));self.assertIn(noop,(0,1))
   if capacities is None:capacities=(min(MAX,bytesn+29),min(MAX,bytesp+31))
   n,p=Buffer(capacities[0],fill=0xa5),Buffer(capacities[1],fill=0xa5);outmeta=Buffer(metadata_capacity,fill=0xa5)
   status=self.lib.pc_bedrock_body_write(*args(owned),streaming,n.ptr,n.size,p.ptr,p.size,outmeta.ptr,outmeta.size);type(self).native_calls+=1
   if status:
    for b in [n,p,outmeta]:self.assertEqual(b.bytes(),FILL*b.size)
    result=None
   else:
    self.assertEqual(outmeta.bytes(),meta.bytes());self.assertEqual(n.bytes()[bytesn:],FILL*(n.size-bytesn));self.assertEqual(p.bytes()[bytesp:],FILL*(p.size-bytesp))
    nodes,strings=n.bytes()[:bytesn],p.bytes()[:bytesp];nv,pv=Buffer(nodes),Buffer(strings)
    length=self.serializer.pc_value_json_size(nv.ptr,nv.size,pv.ptr,pv.size,0);type(self).native_calls+=1;self.assertLess(length,0x80000000)
    output=Buffer(length+23,fill=0xa5);written=self.serializer.pc_value_json_write(nv.ptr,nv.size,pv.ptr,pv.size,0,output.ptr,output.size);type(self).native_calls+=1;self.assertEqual(written,length)
    self.assertEqual(output.bytes()[length:],FILL*23);body_json=output.bytes()[:length].decode()
    result=dict(ok=True,model=strings[mo:mo+ml].decode(),body=json.loads(body_json),body_json=body_json,body_typed=typed_value(nodes,strings,0),noop_tool=bool(noop))
    for b in [nv,pv,output]:b.assert_canaries()
   for b in [n,p,outmeta]:b.assert_canaries()
  for b,raw in zip(owned,buffers):self.assertEqual(b.bytes(),raw);b.assert_canaries()
  meta.assert_canaries();return status,result
 def raw_call(self,buffers,streaming,writing,capacities=(4096,4096,47),expected=None):
  owned=list(map(Buffer,buffers));n,p,m=[Buffer(cap,fill=0xa5) for cap in capacities]
  fn=self.lib.pc_bedrock_body_write if writing else self.lib.pc_bedrock_body_size
  output=[n,p,m] if writing else [m]
  status=fn(*args(owned),streaming,*args(output));type(self).native_calls+=1
  if expected is not None:self.assertEqual(status,expected)
  if status:
   for b in [n,p,m]:self.assertEqual(b.bytes(),FILL*b.size)
  for b,raw in zip(owned,buffers):self.assertEqual(b.bytes(),raw)
  for b in owned+[n,p,m]:b.assert_canaries()
  return status,[b.bytes() for b in (n,p,m)]
 def pipeline(self,case):
  buffers,error=self.resolve(case)
  if error is not None:return error
  status,result=self.execute(buffers,int(case['streaming']))
  if status:return dict(ok=False,error=(CONTEXT_ERRORS|ADAPTER_ERRORS).get(status,hex(status)))
  return result
 def test_01_full_original_prepare_corpus(self):
  value=fixture()
  for (label,case),observation in zip(cases(),value['observations'],strict=True):
   with self.subTest(label=label):
    observed=self.pipeline(case);self.assertEqual(observed,observation['result']);type(self).retained+=1
    if self.oracle:self.assertEqual(original.observe(self.oracle,case),observation['result']);type(self).live+=2

 def test_02_all_output_capacities_and_error_precedence(self):
  case=base();case['request'].update(system_instruction='system',extra={'effort':'high','latency':'optimized','enable_prompt_caching':True},
    context={'messages':[message('assistant',None,tool_calls=[call()]),message('tool','{"z":1,"a":-0.0}')],'tools':[tool()]})
  buffers,error=self.resolve(case);self.assertIsNone(error);status,out=self.raw_call(buffers,1,False);self.assertEqual(status,0)
  _,nb,pb,*_=struct.unpack('<8I',out[2][:32])
  for index,limit in [(0,nb),(1,pb),(2,32)]:
   for capacity in sorted({0,1,max(0,limit-1)}|({*range(32)} if index==2 else set())):
    capacities=[nb,pb,32];capacities[index]=capacity;self.raw_call(buffers,1,True,tuple(capacities),SMALL)
  for capacity in range(32):self.raw_call(buffers,1,False,(0,0,capacity),SMALL)
  self.raw_call(buffers,1,True,(nb,pb,32),0)
  if self.oracle:self.assertEqual(self.pipeline(case),original.observe(self.oracle,case));type(self).live+=2
  bad=base();bad['request']['context']['messages']=[message(content=[file_part(mime='bad')])]
  b,e=self.resolve(bad);self.assertIsNone(e)
  for writing in [False,True]:self.raw_call(b,1,writing,(0,0,0),0x80001010)
  b=list(buffers);b[0]=b[0][:-1];b[4]=b''
  for writing in [False,True]:self.raw_call(b,2,writing,(0,0,0),0x80000b01)

 def test_03_resolved_and_foreign_descriptor_admission(self):
  buffers,error=self.resolve(base());self.assertIsNone(error)
  for length in list(range(64))+[65]:
   b=list(buffers);b[4]=(b[4]+b'\0')[:length]
   for writing in [False,True]:self.raw_call(b,1,writing,expected=BAD)
  mutations=[(0,0,4),(4,128,4),(8,NONE,4),(12,NONE,4),(16,1,4),(24,1,8),(32,1,8),(40,1,8),(48,0,4),(52,NONE-1,4),(56,3,4),(60,6,4)]
  for at,value,width in mutations:
   b=list(buffers);r=bytearray(b[4]);struct.pack_into('<I' if width==4 else '<Q',r,at,value);b[4]=bytes(r)
   for writing in [False,True]:self.raw_call(b,1,writing,expected=BAD)
  for mode in [2,0xffffffff]:
   for writing in [False,True]:self.raw_call(buffers,mode,writing,expected=BAD)
  for which in [0,2]:
   b=list(buffers);b[which]=b'bad'
   for writing in [False,True]:self.raw_call(b,1,writing,expected=0x80000b01 if which==0 else 0x80000b02)
  for writing in [False,True]:
   owned=list(map(Buffer,buffers));n,p,m=Buffer(4096,fill=0xa5),Buffer(4096,fill=0xa5),Buffer(32,fill=0xa5);output=[n,p,m] if writing else [m];a=args(owned)+[1]+args(output);fn=self.lib.pc_bedrock_body_write if writing else self.lib.pc_bedrock_body_size
   positions=[0,2,4,6,8]+([11,13,15] if writing else [11])
   for position in positions:
    for ptr,length,status in [(1,MAX+1,1),(0,1,2),((1<<64)-8,16,3)]:
     changed=a.copy();changed[position:position+2]=[C.c_void_p(ptr),length];self.assertEqual(fn(*changed),status<<32);type(self).native_calls+=1
   for source in owned:
    if source.size:
     changed=a.copy();changed[11:13]=[source.ptr,source.size];self.assertEqual(fn(*changed),4<<32);type(self).native_calls+=1
   if writing:
    for position in [13,15]:changed=a.copy();changed[position:position+2]=[n.ptr,n.size];self.assertEqual(fn(*changed),4<<32);type(self).native_calls+=1
   for b in [n,p,m]:self.assertEqual(b.bytes(),FILL*b.size);b.assert_canaries()

 def test_04_unaligned_buffers_and_pool_sharing(self):
  cases_to_try=[base()]
  for mode in ['text','redacted','tools']:
   case=base()
   if mode=='redacted':case['request']['context']['messages']=[message('assistant',[dict(type='bedrock_redacted',data=[255,0,128,1])])]
   elif mode=='tools':case['request']['context'].update(messages=[message('assistant',None,tool_calls=[call(arguments={'':'','z':-0.0,'a':[1,1.0]})])],tools=[tool(parameters={'':{},'type':'object'})])
   cases_to_try.append(case)
  for case in cases_to_try:
   data,error=self.resolve(case);self.assertIsNone(error);status,expected=self.raw_call(data,int(case['streaming']),True);self.assertEqual(status,0)
   for offset in range(1,8):
    owned=[Buffer(FILL*offset+raw) for raw in data];outputs=[Buffer(FILL*offset+FILL*capacity) for capacity in [4096,4096,47]];a=[]
    for b,raw in zip(owned,data):a.extend([C.c_void_p(b.ptr.value+offset),len(raw)])
    a.append(int(case['streaming']))
    for b in outputs:a.extend([C.c_void_p(b.ptr.value+offset),b.size-offset])
    result=self.lib.pc_bedrock_body_write(*a);type(self).native_calls+=1;self.assertEqual(result,0)
    for b,wanted in zip(outputs,expected):self.assertEqual(b.bytes(),FILL*offset+wanted);b.assert_canaries()
    for b,raw in zip(owned,data):self.assertEqual(b.bytes(),FILL*offset+raw);b.assert_canaries()

 def test_05_explicit_extent_profiles_and_json_fallback(self):
  data,error=self.resolve_inputs(typed_inputs(base()));self.assertIsNone(error)
  _,out=self.raw_call(data,1,False);minimum=struct.unpack('<8I',out[2][:32]);d,cp,n,vp,r=data
  padding=MAX-minimum[2];bounded=(d,cp+b'\xff'*padding,n,vp,r)
  status,out=self.raw_call(bounded,1,False);self.assertEqual(status,0);self.assertEqual(struct.unpack('<8I',out[2][:32])[2],MAX)
  self.raw_call(bounded,1,True,(minimum[1],MAX,32),0)
  beyond=(d,cp+b'\xff'*(padding+1),n,vp,r)
  for writing in [False,True]:self.raw_call(beyond,1,writing,(0,0,0),LIMIT)
  for count,wanted in [(4368,0),(4369,LIMIT)]:
   case=base();case['request']['context']['messages']=[message('user' if i%2==0 else 'assistant','x') for i in range(count)]
   buffers,error=self.resolve_inputs(typed_inputs(case));self.assertIsNone(error)
   status,output=self.raw_call(buffers,1,False,expected=wanted)
   if not status:
    metadata=struct.unpack('<8I',output[2][:32]);self.assertEqual(metadata[0],3+count*5);self.raw_call(buffers,1,True,(metadata[1],metadata[2],32),0)
   else:self.raw_call(buffers,1,True,(0,0,0),LIMIT)
  tool_text='{"x":['+','.join(['0']*32768)+']}'
  for trailing,wanted in [('',LIMIT),(' trailing',0)]:
   case=base();case['request']['context']['messages']=[message('tool',tool_text+trailing)]
   buffers,error=self.resolve_inputs(typed_inputs(case));self.assertIsNone(error);self.raw_call(buffers,1,False,expected=wanted)
   if wanted:self.raw_call(buffers,1,True,(0,0,0),wanted)
   elif self.oracle:self.assertEqual(self.execute(buffers,1)[1],original.observe(self.oracle,case));type(self).live+=2
 def test_06_direct_native_and_generation_identity(self):
  receipt=self.lib.hia_receipt;source=self.lib.hia_artifact.with_suffix('.source.hia').read_bytes()
  self.assertEqual(source.count(b'\nfn '),128);self.assertLessEqual(len(source.splitlines()),16384);self.assertLessEqual(len(source),MAX)
  claims=receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for key in ['fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used']:self.assertFalse(claims[key])
  result=subprocess.run([sys.executable,'-B',str(HIA_ROOT/'services/generate_bedrock_body.py'),'--check'],capture_output=True,text=True,timeout=30);self.assertEqual(result.returncode,0,result.stderr or result.stdout)
 def test_07_source_and_output_evidence_mutations_are_rejected(self):
  value=fixture();index=next(i for i,row in enumerate(value['observations']) if row['result']['ok'])
  def change():
   result=dict(value);result['observations']=list(value['observations']);result['observations'][index]=copy.deepcopy(value['observations'][index]);result['receipt']=copy.deepcopy(value['receipt']);return result
  for field,replacement in [('model','changed'),('noop_tool',True),('body_typed',['obj',[]]),('body_json','{}')]:
   altered=change();altered['observations'][index]['result'][field]=replacement
   with self.assertRaises(ValueError):fixture(altered)
  for field in ['cases','original_prepare_calls','original_body_serializations','original_request_conversions']:
   altered=change();altered['receipt']['execution'][field]+=1
   with self.assertRaisesRegex(ValueError,'observations differ'):fixture(altered)
  for field in ['bridge_sha256','builder_sha256']:
   altered=change();altered['receipt'][field]='0'*64
   with self.assertRaisesRegex(ValueError,'source identity'):fixture(altered)

 def test_08_all_allocation_failures_are_atomic_and_erase_owners(self):
  compiler=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(compiler)
  with tempfile.TemporaryDirectory(prefix='bedrock-body-alloc-') as directory:
   source,library=Path(directory)/'alloc.c',Path(directory)/'alloc.so';source.write_text(ALLOCATOR_C)
   subprocess.run([compiler,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=60)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout);evidence=json.loads(result.stdout);type(self).allocation=evidence
   self.assertEqual(evidence['status'],'PASS');self.assertGreater(evidence['fault_cases'],200)

ALLOCATOR_C=allocator_source()+r'''
typedef uint64_t (*SZ)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t);
typedef uint64_t (*WR)(void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t bedrock_body_fault(void *fn,const uint64_t *a,uint64_t writing,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;uint64_t result;
 if(writing)result=((WR)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9],(uint32_t)a[10],(void*)(uintptr_t)a[11],a[12],(void*)(uintptr_t)a[13],a[14],(void*)(uintptr_t)a[15],a[16]);
 else result=((SZ)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(void*)(uintptr_t)a[4],a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9],(uint32_t)a[10],(void*)(uintptr_t)a[15],a[16]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''
def allocation_probe():
 BedrockBodyTests.setUpClass();test=BedrockBodyTests();lib=test.lib;fault=C.CDLL(None).bedrock_body_fault
 fault.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fault.restype=C.c_uint64
 samples=[]
 contexts=[dict(messages=[message()]),{},dict(messages=[message(content=[file_part()])]),
   dict(messages=[message('assistant',[dict(type='bedrock_redacted',data=[0,255,128])])]),
   dict(messages=[message('assistant',[dict(type='bedrock_reasoning',text='secret',signature='sig')])]),
   dict(messages=[message('system',[dict(type='text',text='secret'),dict(type='text',text='')]),message()]),
   dict(messages=[message(content=[file_part(mime='bad')])]),
   dict(messages=[message('assistant',None,tool_calls=[call()]),message('tool','{"x":"secret","x":{"z":[1,-0.0,"é"]}}')]),
   dict(messages=[message('assistant',None,tool_calls=[call()])],tools=[tool()],tool_choice={'function':'missing'}),
   dict(messages=[message('assistant',[file_part()])]),dict(messages=[message(content=[file_part(data='s3://bucket?x')])])]
 contexts.extend(dict(messages=[message('tool',x)]) for x in ['plain','[]','{}','{"a":1}','{"x":1e-320,"text":"secret\\u0000"}',
   '{bad}','{"x":1e999}','{"x":'+'['*128+'0'+']'*128+'}',
   '{"x":['+','.join(['0']*32768)+']}', '{"x":['+','.join(['0']*32768)+']} trailing'])
 for context in contexts:
  case=base();case['request']['context']=context;buffers,error=test.resolve_inputs(typed_inputs(case));assert error is None,error;samples.append(buffers)
 good=samples[0];d,cp,n,vp,r=good;samples.extend([(d[:-1],cp,n,vp,r),(d,cp,n+b'x',vp,r),(d,cp,n,vp,r[:-1]),(d,cp+b'\xff'*(MAX-len(cp)),n,vp,r)])
 paths=faults=maximum=0
 for buffers in samples:
  for writing in [False,True]:
   for small in [False,True]:
    owned=list(map(Buffer,buffers));n,p,m=Buffer(4096,fill=0xa5),Buffer(131072,fill=0xa5),Buffer(0 if small else 32,fill=0xa5)
    a=(C.c_uint64*17)(*[x for b in owned for x in (b.ptr.value,b.size)],1,n.ptr.value,n.size,p.ptr.value,p.size,m.ptr.value,m.size);stats=(C.c_uint64*6)()
    fn=C.cast(lib.pc_bedrock_body_write if writing else lib.pc_bedrock_body_size,C.c_void_p);before=[b.bytes() for b in (n,p,m)]
    result=fault(fn,a,int(writing),0,stats);requests=stats[0];paths+=1;maximum=max(maximum,stats[5])
    assert stats[1]==stats[2] and stats[3]==stats[4]==0,(writing,result,list(stats))
    if result:assert [b.bytes() for b in (n,p,m)]==before
    for failure in range(1,requests+1):
     for b in (n,p,m):C.memset(b.ptr,0xa5,b.size)
     result=fault(fn,a,int(writing),failure,stats);faults+=1
     assert result==ALLOC,(writing,failure,hex(result),list(stats));assert [b.bytes() for b in (n,p,m)]==before
     assert stats[1]==stats[2] and stats[3]==stats[4]==0,(writing,failure,list(stats))
     for b,raw in zip(owned,buffers):assert b.bytes()==raw
     for b in owned+[n,p,m]:b.assert_canaries()
 print(json.dumps(dict(status="PASS",paths=paths,fault_cases=faults,maximum_live=maximum,live_owners=0,dirty_frees=0)),flush=True)
if __name__=="__main__":
 if len(sys.argv)==2 and sys.argv[1]=="--allocation-probe":allocation_probe()
 else:unittest.main()
