"""Atomic native request admission and original Bedrock prepare composition."""
from __future__ import annotations
import copy,ctypes as C,gzip,hashlib,importlib.util,json,math,os,random,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
import test_bedrock_body_native as body
import test_context_value_native as context_value
import test_completion_request_value_native as request_value
import build_completion_request_value_oracle as request_original
from completion_request_value_cases import cases as request_cases,wire as request_wire,defaults
from bedrock_body_cases import cases,wire,base,message,call,tool,file_part
HERE=Path(__file__).resolve().parent
MAX=1<<20
FOREST,INDEX,SCHEMA,SMALL,ALLOC,LIMIT,INTERNAL=range(0x80001201,0x80001208)
FILL=b'\xa5'
def args(bs):return [x for b in bs for x in (b.ptr,b.size)]
def node_at(nodes,pool,index,key):
 stop=struct.unpack_from('<I',nodes,index*48+8)[0];i=index+1
 while i<stop:
  row=struct.unpack_from('<8I2Q',nodes,i*48)
  if pool[row[6]:row[6]+row[7]].decode()==key:return i
  i=row[2]
 raise AssertionError(('missing input node',key))
def exclusion(case):
 for key in ['request_temperature_bits','settings_temperature_bits','settings_top_p_bits']:
  if key in case and not math.isfinite(struct.unpack('<d',struct.pack('<Q',case[key]))[0]):return 'post-serde-nonfinite-bits'
 context=case['request']['context']
 if isinstance(context,dict):
  for m in context.get('messages',[]):
   if isinstance(m,dict) and isinstance(m.get('content'),list):
    for p in m['content']:
     if isinstance(p,dict) and p.get('type')=='bedrock_redacted' and len(p['data'])>=65535:return 'opaque-byte-array-profile'
 return None
def stage_error(status):
 if 0x80001210<=status<=0x80001220:return body.CONTEXT_ERRORS[status-0x700]
 if 0x80001230<=status<=0x8000123b:return body.SETTING_ERRORS[status-0x720]
 return hex(status)
class BedrockAdmissionTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('services/bedrock_admission');body.BedrockBodyTests.setUpClass();cls.body=body.BedrockBodyTests()
  cls.native_calls=cls.paired=cls.schema_cases=cls.live=0;cls.excluded={};cls.allocation=None
  cls.schema_live=0;path=os.environ.get('PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE');cls.request_oracle=request_original.load(path) if path else None
 @classmethod
 def tearDownClass(cls):print(json.dumps(dict(admission_paired=cls.paired,request_schema_cases=cls.schema_cases,fresh_prepare_calls=cls.live,fresh_request_calls=cls.schema_live,native_calls=cls.native_calls,body_native_calls=body.BedrockBodyTests.native_calls,excluded=cls.excluded,allocation=cls.allocation)),flush=True)
 def input_case(self,case):
  request=body.complete_request(case);changes=[]
  for key,path in [('request_temperature_bits',['temperature']),('settings_temperature_bits',['settings','temperature','value']),('settings_top_p_bits',['settings','top_p','value'])]:
   if key not in case:continue
   self.assertTrue(math.isfinite(struct.unpack('<d',struct.pack('<Q',case[key]))[0]))
   if len(path)==1:request['temperature']=0.0
   else:
    if 'settings' not in request:request['settings']=defaults()
    request['settings'][path[1]]={'state':'value','value':0.0}
   changes.append((path,case[key]))
  source=Buffer(wire(request));meta=Buffer(16);lib=self.body.json;status=lib.pc_json_forest_size(source.ptr,source.size,meta.ptr,meta.size);type(self).native_calls+=1;self.assertEqual(status,0)
  count,nb,pb,tokens=struct.unpack('<4I',meta.bytes());n,p=Buffer(nb),Buffer(pb);status=lib.pc_json_forest_parse(source.ptr,source.size,n.ptr,n.size,p.ptr,p.size,meta.ptr,meta.size);type(self).native_calls+=1;self.assertEqual(status,0)
  nodes=bytearray(n.bytes());pool=p.bytes()
  for path,bits in changes:
   i=0
   for key in path:i=node_at(nodes,pool,i,key)
   self.assertEqual(struct.unpack_from('<I',nodes,i*48)[0],4);struct.pack_into('<Q',nodes,i*48+32,bits)
  for b in [source,meta,n,p]:b.assert_canaries()
  self.assertEqual(source.bytes(),wire(request));return bytes(nodes),pool,0
 def raw_call(self,buffers,writing,capacities=(4096,4096,83,47),expected=None):
  nodes,pool,root=buffers;n,p=Buffer(nodes),Buffer(pool);d,q,r,m=[Buffer(cap,fill=0xa5) for cap in capacities]
  fn=self.lib.pc_bedrock_admission_extract if writing else self.lib.pc_bedrock_admission_size
  outputs=[d,q,r,m] if writing else [m];status=fn(n.ptr,n.size,p.ptr,p.size,root,*args(outputs));type(self).native_calls+=1
  if expected is not None:self.assertEqual(status,expected)
  if status:
   for b in [d,q,r,m]:self.assertEqual(b.bytes(),FILL*b.size)
  self.assertEqual((n.bytes(),p.bytes()),(nodes,pool))
  for b in [n,p,d,q,r,m]:b.assert_canaries()
  return status,[b.bytes() for b in [d,q,r,m]]
 def execute(self,buffers):
  status,outputs=self.raw_call(buffers,False)
  if status:self.raw_call(buffers,True,(0,0,0,0),status);return status,None
  metadata=struct.unpack('<8I',outputs[3][:32]);version,context_root,nb,pb,rb,root,ncount,pcount=metadata
  self.assertEqual((version,rb,root,ncount,pcount),(1,64,buffers[2],len(buffers[0])//48,len(buffers[1])));self.assertEqual(outputs[3][32:],FILL*15)
  capacities=(min(MAX,nb+19),min(MAX,pb+23),83,47);status,out=self.raw_call(buffers,True,capacities,0)
  self.assertEqual(out[3],outputs[3]);self.assertEqual(out[0][nb:],FILL*(capacities[0]-nb));self.assertEqual(out[1][pb:],FILL*(capacities[1]-pb));self.assertEqual(out[2][64:],FILL*19)
  return 0,(out[0][:nb],out[1][:pb],buffers[0],buffers[1],out[2][:64])
 def pipeline(self,case):
  status,values=self.execute(self.input_case(case))
  if status:return dict(ok=False,error=stage_error(status))
  status,observed=self.body.execute(values,int(case['streaming']))
  if status:return dict(ok=False,error=(body.CONTEXT_ERRORS|body.ADAPTER_ERRORS).get(status,hex(status)))
  return observed
 def test_01_original_prepare_value_domain(self):
  evidence=body.fixture();excluded={}
  for (label,case),row in zip(cases(),evidence['observations'],strict=True):
   reason=exclusion(case)
   if reason:excluded.setdefault(reason,[]).append(label);continue
   with self.subTest(label=label):
    actual=self.pipeline(case);self.assertEqual(actual,row['result']);type(self).paired+=1
    if self.body.oracle:self.assertEqual(body.original.observe(self.body.oracle,case),actual);type(self).live+=2
  self.assertEqual({k:len(v) for k,v in excluded.items()},{'opaque-byte-array-profile':2,'post-serde-nonfinite-bits':18});self.assertEqual(type(self).paired,2742);type(self).excluded=excluded
 def reference(self,buffers,witness=None):
  nodes,pool,root=buffers;n,p=Buffer(nodes),Buffer(pool);fields,meta=Buffer(128),Buffer(16)
  status=self.body.request.pc_completion_request_value_extract(n.ptr,n.size,p.ptr,p.size,root,fields.ptr,fields.size,meta.ptr,meta.size);type(self).native_calls+=1
  if status:return {0x80000e01:FOREST,0x80000e02:INDEX,0x80000e03:SCHEMA,0x80000e05:ALLOC,0x80000e06:LIMIT}.get(status,INTERNAL),None
  version,ctxroot,nb,pb=struct.unpack('<4I',meta.bytes());self.assertEqual(version,1);d,q,m=Buffer(nb),Buffer(pb),Buffer(32)
  status=self.body.context_value.pc_context_value_extract(n.ptr,n.size,p.ptr,p.size,ctxroot,d.ptr,d.size,q.ptr,q.size,m.ptr,m.size);type(self).native_calls+=1;self.assertEqual(status,0)
  if witness is not None:
   ctx=context_value.witness(d.bytes(),q.bytes(),nodes,pool);self.assertEqual(request_value.fields_witness(fields.bytes(),nodes,pool,ctx),witness)
  status=self.body.context.pc_context_validate(d.ptr,d.size,q.ptr,q.size,n.ptr,n.size,p.ptr,p.size);type(self).native_calls+=1
  if status:self.assertIn(status,body.CONTEXT_ERRORS);return status+0x700,None
  resolved=Buffer(64);status=self.body.settings.pc_bedrock_settings_resolve(fields.ptr,fields.size,n.ptr,n.size,p.ptr,p.size,resolved.ptr,resolved.size);type(self).native_calls+=1
  if status:self.assertIn(status,body.SETTING_ERRORS);return status+0x720,None
  for b in [n,p,fields,meta,d,q,m,resolved]:b.assert_canaries()
  self.assertEqual((n.bytes(),p.bytes()),(nodes,pool));return 0,(d.bytes(),q.bytes(),nodes,pool,resolved.bytes())
 def test_02_original_request_schema_and_typed_witness(self):
  evidence=request_value.fixture();pairs=list(zip(request_cases(),evidence['observations'],strict=True))
  directed=request_value.validate_directed(json.loads(gzip.decompress(request_value.DIRECTED.read_bytes())))
  pairs.extend(zip(request_value.directed_cases(),directed['observations'],strict=True))
  for (label,value),row in pairs:
   with self.subTest(label=label):
    buffers=request_wire(value);status,output=self.execute(buffers)
    if row['schema_status']:self.assertEqual(status,SCHEMA)
    else:
     wanted,reference=self.reference(buffers,row['witness']);self.assertEqual(status,wanted)
     if not status:self.assertEqual(output,reference)
    if self.request_oracle:
     actual=request_original.observe(self.request_oracle,*buffers);self.assertEqual(actual,{k:row[k] for k in ['schema_status','witness']});type(self).schema_live+=1+(actual['schema_status']==0)
    type(self).schema_cases+=1
 def test_03_stage_error_domains_and_capacity_precedence(self):
  cases_to_try=[
   ({'model':'m','context':{'messages':[message('assistant',[{'type':'bedrock_reasoning','text':'','signature':''}])]},'settings':dict(defaults(),base={'model':{'state':'null'},'extra':{}})},0x80001210),
   ({'model':'m','context':{'messages':[message()]},'settings':dict(defaults(),base={'model':{'state':'null'},'extra':{}})},0x80001230),
   ({'model':'..','context':{'messages':[{'role':'tool'}]},'max_tokens':0},0x8000121c),
   ({'model':'..','context':{},'max_tokens':0},0x80001231),
   ({'model':'m','context':{},'max_tokens':0,'temperature':2.0},0x80001232),
   ({'model':'m','context':{},'temperature':2.0,'extra':{'unknown':True}},0x80001233),
   ({'model':'m','context':None},SCHEMA)]
  for value,code in cases_to_try:
   buffers=request_wire(value)
   for writing in [False,True]:self.raw_call(buffers,writing,(0,0,0,0),code)
   if self.body.oracle and code!=SCHEMA:self.assertEqual(body.original.observe(self.body.oracle,{'request':value,'streaming':True}),{'ok':False,'error':stage_error(code)});type(self).live+=2
  buffers=self.input_case(base());_,out=self.raw_call(buffers,False,expected=0);meta=struct.unpack('<8I',out[3][:32]);limits=[meta[2],meta[3],64,32]
  for index,limit in enumerate(limits):
   values=range(limit) if index>=2 else sorted({0,1,limit//2,limit-1})
   for cap in values:
    capacities=limits.copy();capacities[index]=cap;self.raw_call(buffers,True,tuple(capacities),SMALL)
  for cap in range(32):self.raw_call(buffers,False,(0,0,0,cap),SMALL)
  self.raw_call(buffers,True,tuple(limits),0)
 def test_04_selected_subtree_lifetimes_unaligned_and_foreign_guards(self):
  from value_forest_fixture import Forest
  value=body.complete_request(base());value['context']={'messages':[message('assistant',None,tool_calls=[call(arguments={'z':-0.0,'a':[1,1.0]})])],'tools':[tool()]}
  forest=Forest();forest.add({'unused':['before']});container=forest.add({'before':None,'request':value,'tail':'after'});nodes,pool=forest.wire();root=node_at(nodes,pool,container,'request');buffers=(nodes,pool,root)
  status,owned=self.execute(buffers);self.assertEqual(status,0);self.assertEqual(self.reference(buffers)[1],owned)
  if self.body.oracle:self.assertEqual(self.body.execute(owned,1)[1],body.original.observe(self.body.oracle,{'request':value,'streaming':True}));type(self).live+=2
  _,reference=self.raw_call(buffers,True);sizes=[4096,4096,83,47]
  for offset in range(1,8):
   inputs=[Buffer(FILL*offset+raw) for raw in buffers[:2]];outputs=[Buffer(FILL*offset+FILL*cap) for cap in sizes];a=[]
   for b,raw in zip(inputs,buffers[:2]):a.extend([C.c_void_p(b.ptr.value+offset),len(raw)])
   a.append(root)
   for b,cap in zip(outputs,sizes):a.extend([C.c_void_p(b.ptr.value+offset),cap])
   self.assertEqual(self.lib.pc_bedrock_admission_extract(*a),0);type(self).native_calls+=1
   for b,want in zip(outputs,reference):self.assertEqual(b.bytes(),FILL*offset+want);b.assert_canaries()
   for b,raw in zip(inputs,buffers[:2]):self.assertEqual(b.bytes(),FILL*offset+raw);b.assert_canaries()
  for bad,want in [((b'',b'',0),INDEX),((b'x',b'',0),FOREST),((nodes,pool,len(nodes)//48),INDEX),((nodes,pool,0xffffffff),INDEX)]:
   for writing in [False,True]:self.raw_call(bad,writing,expected=want)
  for writing in [False,True]:
   n,p=Buffer(nodes),Buffer(pool);out=[Buffer(x,fill=0xa5) for x in sizes];used=out if writing else [out[-1]];a=args([n,p])+[root]+args(used);fn=self.lib.pc_bedrock_admission_extract if writing else self.lib.pc_bedrock_admission_size
   positions=[0,2]+([5,7,9,11] if writing else [5])
   for position in positions:
    for pointer,length,code in [(1,MAX+1,1),(0,1,2),((1<<64)-8,16,3)]:
     changed=a.copy();changed[position:position+2]=[C.c_void_p(pointer),length];self.assertEqual(fn(*changed),code<<32);type(self).native_calls+=1
   for b in [n,p]:
    changed=a.copy();changed[5:7]=[b.ptr,b.size];self.assertEqual(fn(*changed),4<<32);type(self).native_calls+=1
   if writing:
    for position in [7,9,11]:changed=a.copy();changed[position:position+2]=[out[0].ptr,out[0].size];self.assertEqual(fn(*changed),4<<32);type(self).native_calls+=1
   for b in out:self.assertEqual(b.bytes(),FILL*b.size);b.assert_canaries()
 def test_05_every_original_context_and_settings_error_domain(self):
  import context_value_cases as cv
  import test_bedrock_settings_native as settings_test
  import bedrock_settings_cases as settings_cases
  selected={};evidence=context_value.fixture()
  for (label,value),row in zip(cv.cases(),evidence['observations'],strict=True):
   if row['schema_status']==0 and row['validation'] and row['validation'] not in selected:selected[row['validation']]=(label,value)
  self.assertEqual(set(selected),set(body.CONTEXT_ERRORS))
  for code,(label,value) in selected.items():
   # The independently retained Context error must precede invalid model/max.
   buffers=request_wire({'model':'..','context':value,'max_tokens':0})
   for writing in [False,True]:self.raw_call(buffers,writing,(0,0,0,0),code+0x700)
  selected={};rows=settings_cases.cases();evidence=settings_test.fixture(rows)
  for case,row in zip(rows,evidence['results'],strict=True):
   if not row['ok'] and row['error'] not in selected:selected[row['error']]=case
  self.assertEqual(set(selected),set(body.SETTING_ERRORS.values()));codes={text:code for code,text in body.SETTING_ERRORS.items()}
  for text,case in selected.items():
   buffers=self.input_case(case)
   for writing in [False,True]:self.raw_call(buffers,writing,(0,0,0,0),codes[text]+0x720)
   if self.body.oracle:self.assertEqual(body.original.observe(self.body.oracle,dict(case,streaming=True)),{'ok':False,'error':text});type(self).live+=2
 def test_06_context_pool_profile_and_atomic_refusals(self):
  nodes,pool,root=self.input_case(base());buffers=(nodes,pool+b'\xff'*(MAX-len(pool)),root)
  status,out=self.raw_call(buffers,False,expected=0);meta=struct.unpack('<8I',out[3][:32]);self.assertEqual(meta[3],MAX)
  self.raw_call(buffers,True,(meta[2],MAX,64,32),0)
  case=base();case['request']['context']['messages']=[message('assistant',[dict(type='bedrock_redacted',data=[255])])]
  nodes,pool,root=self.input_case(case);buffers=(nodes,pool+b'\xff'*(MAX-len(pool)),root)
  for writing in [False,True]:self.raw_call(buffers,writing,(0,0,0,0),LIMIT)
 def test_07_static_composition_and_manifest_fail_closed(self):
  services=HIA_ROOT/'services';sys.path.insert(0,str(services))
  import generate_bedrock_admission as generator
  source,manifest=generator.compose();self.assertEqual((services/'bedrock_admission.hia').read_text(),source)
  self.assertEqual(json.loads((services/'bedrock_admission.inputs.json').read_text()),manifest)
  self.assertEqual((manifest['complete_union_functions'],manifest['selected_function_count'],manifest['assembled_lines']),(121,108,16117))
  self.assertLessEqual(manifest['assembled_bytes'],MAX);self.assertEqual(manifest['imported_function_transform'],'none')
  original_functions={}
  for row in manifest['source_inputs']:
   for item in generator.split_functions((HIA_ROOT/(row['module']+'.hia')).read_bytes(),row['module']):original_functions[item['name']]=item['source']
  wrapper=generator.wrapper_source()
  for item in generator.split_functions(wrapper.encode(),'wrapper'):original_functions[item['name']]=item['source']
  for item in generator.split_functions(source.encode(),'result'):self.assertEqual(item['source'],original_functions[item['name']])
  mutated=[wrapper.replace('"function":"pc_context_validate"','"function":"missing_function"',1),
   wrapper.replace('"function":"pc_context_validate"','"function":"pc_context_validate","function":"pc_context_validate"',1),
   wrapper.replace(' = call(',' = call.indirect(',1),wrapper+'unparsed trailing source\n',
   wrapper+'fn unused(v0:u32) -> (u32) effects(read,write,trap) entry(entry)\nblock entry(v0:u32)\n  v1:u32 = call(v0) {"function":"missing_function"}\n  ret(v1)\nend\n']
  for changed in mutated:
   with self.assertRaises(ValueError):generator.compose(wrapper=changed)
  with tempfile.TemporaryDirectory(prefix='admission-compose-') as directory:
   target=Path(directory);names={row['path'] for row in manifest['generator_inputs']}
   for row in manifest['source_inputs']:names.update([row['module']+'.hia',row['module']+'.abi.json'])
   for name in names:
    dest=target/name;dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(HIA_ROOT/name,dest)
   self.assertEqual(generator.compose(target),(source,manifest))
   for name in ['bedrock_admission.hia','bedrock_admission.abi.json','bedrock_admission.inputs.json']:shutil.copyfile(services/name,target/'services'/name)
   command=[sys.executable,'-B',str(target/'services/generate_bedrock_admission.py'),'--check']
   result=subprocess.run(command,capture_output=True,text=True,timeout=30);self.assertEqual(result.returncode,0,result.stderr)
   altered=copy.deepcopy(manifest);altered['selected_functions'].pop();(target/'services/bedrock_admission.inputs.json').write_text(json.dumps(altered))
   result=subprocess.run(command,capture_output=True,text=True,timeout=30);self.assertNotEqual(result.returncode,0);self.assertIn('inputs.json',result.stderr)
   module=target/'services/context.abi.json';contract=json.loads(module.read_text());contract['dependencies'].append('services/context');module.write_text(json.dumps(contract))
   with self.assertRaisesRegex(ValueError,'cyclic'):generator.compose(target)
  result=subprocess.run([sys.executable,'-B',str(services/'generate_bedrock_admission.py'),'--check'],capture_output=True,text=True,timeout=30);self.assertEqual(result.returncode,0,result.stderr)
  claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for key in ['fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used']:self.assertFalse(claims[key])
 def test_08_all_allocations_erase_owners_and_preserve_public_outputs(self):
  compiler=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(compiler)
  with tempfile.TemporaryDirectory(prefix='bedrock-admission-alloc-') as directory:
   source,library=Path(directory)/'alloc.c',Path(directory)/'alloc.so';source.write_text(ALLOCATOR_C)
   subprocess.run([compiler,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=60)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout);evidence=json.loads(result.stdout);type(self).allocation=evidence
   self.assertEqual(evidence['status'],'PASS');self.assertGreater(evidence['fault_cases'],200)

ALLOCATOR_C=context_value.allocator_source()+r'''
typedef uint64_t (*SZ)(void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t);
typedef uint64_t (*EX)(void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t admission_fault(void *fn,const uint64_t *a,uint64_t writing,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;uint64_t result;
 if(writing)result=((EX)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(void*)(uintptr_t)a[5],a[6],(void*)(uintptr_t)a[7],a[8],(void*)(uintptr_t)a[9],a[10],(void*)(uintptr_t)a[11],a[12]);
 else result=((SZ)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(void*)(uintptr_t)a[11],a[12]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''
def allocation_probe():
 lib=load_module('services/bedrock_admission');fault=C.CDLL(None).admission_fault
 fault.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fault.restype=C.c_uint64
 values=[None,{},True,{'model':'m','context':None},{'model':'m','context':{}},body.complete_request(base()),
  {'model':'m','context':{'messages':[message('assistant',[dict(type='bedrock_redacted',data=[0,255])])]}},
  {'model':'m','context':{'messages':[{'role':'tool'}]}},
  {'model':'..','context':{}},{'model':'m','context':{},'max_tokens':0},
  {'model':'m','context':{},'temperature':2.0},{'model':'m','context':{},'extra':{'unknown':True}},
  {'model':'m','context':{'messages':[message('assistant',None,tool_calls=[call()])],'tools':[tool()]}},
  {'model':'m','context':{'messages':[message('assistant',[dict(type='bedrock_reasoning',text='secret',signature='sig')])]},'system_instruction':'private'}]
 samples=[request_wire(v) for v in values];nodes,pool,root=samples[5];samples.append((nodes,pool+b'\xff'*(MAX-len(pool)),root))
 nodes,pool,root=samples[6];samples.append((nodes,pool+b'\xff'*(MAX-len(pool)),root));samples.extend([(b'',b'',0),(b'x',b'',0),(samples[5][0],samples[5][1],0xffffffff)])
 paths=faults=peak=0
 for nodes,pool,root in samples:
  for writing in [False,True]:
   for small in [False,True]:
    n,p=Buffer(nodes),Buffer(pool);d,q,r,m=Buffer(4096,fill=0xa5),Buffer(min(MAX,max(4096,len(pool))),fill=0xa5),Buffer(64,fill=0xa5),Buffer(0 if small else 32,fill=0xa5)
    a=(C.c_uint64*13)(n.ptr.value,n.size,p.ptr.value,p.size,root,d.ptr.value,d.size,q.ptr.value,q.size,r.ptr.value,r.size,m.ptr.value,m.size);stats=(C.c_uint64*6)();before=[b.bytes() for b in [d,q,r,m]]
    fn=C.cast(lib.pc_bedrock_admission_extract if writing else lib.pc_bedrock_admission_size,C.c_void_p);status=fault(fn,a,int(writing),0,stats);requests=stats[0];paths+=1;peak=max(peak,stats[5])
    assert stats[1]==stats[2] and stats[3]==stats[4]==0,(writing,hex(status),list(stats))
    if status:assert [b.bytes() for b in [d,q,r,m]]==before
    for failure in range(1,requests+1):
     for b in [d,q,r,m]:C.memset(b.ptr,0xa5,b.size)
     status=fault(fn,a,int(writing),failure,stats);faults+=1
     assert status==ALLOC,(writing,failure,hex(status),list(stats));assert [b.bytes() for b in [d,q,r,m]]==before
     assert stats[1]==stats[2] and stats[3]==stats[4]==0,(writing,failure,list(stats));assert (n.bytes(),p.bytes())==(nodes,pool)
     for b in [n,p,d,q,r,m]:b.assert_canaries()
 print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults,maximum_live=peak,live_owners=0,dirty_frees=0)),flush=True)
if __name__=='__main__':
 if len(sys.argv)==2 and sys.argv[1]=='--allocation-probe':allocation_probe()
 else:unittest.main()
