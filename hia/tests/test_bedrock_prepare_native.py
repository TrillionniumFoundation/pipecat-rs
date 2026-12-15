"""Source-bound native one-call Bedrock preparation and owner controls."""
from pathlib import Path
import copy,ctypes as C,gzip,hashlib,json,os,shutil,struct,subprocess,sys,tempfile,unittest
from native import Buffer,HIA_ROOT,load_module
import test_bedrock_admission_native as admission
import test_bedrock_body_native as body
import test_context_value_native as context_value
import test_completion_request_value_native as request_value
import build_completion_request_value_oracle as request_original
from completion_request_value_cases import cases as request_cases,wire as request_wire
from bedrock_body_cases import cases,base,message,call,tool
MAX=1<<20
BAD,SMALL,ALLOC,LIMIT,INTERNAL=range(0x80001401,0x80001406)
FILL=b'\xa5'
def arguments(buffers):return [value for b in buffers for value in (b.ptr,b.size)]
def result_view(value):return {k:value[k] for k in ('ok','model','body_json','noop_tool')} if value['ok'] else value
def error(status):
 if 0x80001210<=status<=0x8000123b:return admission.stage_error(status)
 return body.ADAPTER_ERRORS.get(status,hex(status))
class BedrockPrepareTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('services/bedrock_prepare');body.BedrockBodyTests.setUpClass()
  cls.reference=admission.BedrockAdmissionTests();cls.reference.lib=body.load('services/bedrock_admission');cls.reference.body=body.BedrockBodyTests()
  admission.BedrockAdmissionTests.native_calls=0
  cls.native_calls=cls.paired=cls.schema_cases=cls.live=cls.schema_live=0;cls.excluded={};cls.allocation=cls.names_review=None
  path=os.environ.get('PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE');cls.request_oracle=request_original.load(path) if path else None
 @classmethod
 def tearDownClass(cls):
  print(json.dumps(dict(prepare_paired=cls.paired,request_schema_cases=cls.schema_cases,prepare_native_calls=cls.native_calls,fresh_prepare_calls=cls.live,fresh_request_calls=cls.schema_live,reference_native_calls=admission.BedrockAdmissionTests.native_calls,body_native_calls=body.BedrockBodyTests.native_calls,excluded=cls.excluded,allocation=cls.allocation,classifiers=cls.names_review)),flush=True)
 def raw_call(self,buffers,streaming,writing,capacities=(4096,2080,47),expected=None):
  nodes,pool,root=buffers;n,p=Buffer(nodes),Buffer(pool);outputs=[Buffer(cap,fill=0xa5) for cap in capacities]
  fn=self.lib.pc_bedrock_prepare_write if writing else self.lib.pc_bedrock_prepare_size
  status=fn(*arguments([n,p]),root,streaming,*arguments(outputs if writing else outputs[-1:]));type(self).native_calls+=1
  if expected is not None:self.assertEqual(status,expected)
  if status:
   for b in outputs:self.assertEqual(b.bytes(),FILL*b.size)
  self.assertEqual((n.bytes(),p.bytes()),(nodes,pool))
  for b in [n,p]+outputs:b.assert_canaries()
  return status,[b.bytes() for b in outputs]
 def execute(self,buffers,streaming):
  status,out=self.raw_call(buffers,streaming,False)
  if status:self.raw_call(buffers,streaming,True,(0,0,0),status);return status,None
  version,nb,mb,noop,mode,r0,r1,r2=struct.unpack('<8I',out[2][:32]);self.assertEqual((version,mode,r0,r1,r2),(1,streaming,0,0,0))
  self.assertIn(noop,[0,1]);self.assertLessEqual(nb,MAX);self.assertLessEqual(mb,2048);self.assertEqual(out[2][32:],FILL*15)
  capacities=(min(MAX,nb+19),mb+17,47);_,written=self.raw_call(buffers,streaming,True,capacities,0)
  self.assertEqual(written[2],out[2]);self.assertEqual(written[0][nb:],FILL*(capacities[0]-nb));self.assertEqual(written[1][mb:],FILL*17)
  return 0,dict(ok=True,model=written[1][:mb].decode(),body_json=written[0][:nb].decode(),noop_tool=bool(noop))
 def test_01_original_prepare_entire_value_domain(self):
  evidence=body.fixture();excluded={}
  for (label,case),row in zip(cases(),evidence['observations'],strict=True):
   reason=admission.exclusion(case)
   if reason:excluded.setdefault(reason,[]).append(label);continue
   with self.subTest(label=label):
    buffers=self.reference.input_case(case);status,actual=self.execute(buffers,int(case['streaming']))
    if status:actual=dict(ok=False,error=error(status))
    self.assertEqual(actual,result_view(row['result']))
    if self.reference.body.oracle:self.assertEqual(result_view(body.original.observe(self.reference.body.oracle,case)),actual);type(self).live+=2
    type(self).paired+=1
  self.assertEqual(type(self).paired,2742);self.assertEqual({k:len(v) for k,v in excluded.items()},{'opaque-byte-array-profile':2,'post-serde-nonfinite-bits':18});type(self).excluded=excluded
 def test_02_original_schema_and_separate_qualified_pipeline(self):
  evidence=request_value.fixture();pairs=list(zip(request_cases(),evidence['observations'],strict=True))
  directed=request_value.validate_directed(json.loads(gzip.decompress(request_value.DIRECTED.read_bytes())))
  pairs.extend(zip(request_value.directed_cases(),directed['observations'],strict=True))
  for (label,value),row in pairs:
   with self.subTest(label=label):
    buffers=request_wire(value);status,actual=self.execute(buffers,1)
    if row['schema_status']:self.assertEqual(status,0x80001203)
    else:
     wanted,typed=self.reference.reference(buffers,row['witness'])
     if wanted:self.assertEqual(status,wanted)
     else:
      wanted,observed=self.reference.body.execute(typed,1);self.assertEqual(status,wanted)
      if not wanted:self.assertEqual(actual,result_view(observed))
    if self.request_oracle:
     original=request_original.observe(self.request_oracle,*buffers);self.assertEqual(original,{k:row[k] for k in ['schema_status','witness']});type(self).schema_live+=1+(original['schema_status']==0)
    type(self).schema_cases+=1
  self.assertEqual(type(self).schema_cases,4243)
 def test_03_policy_order_capacity_and_stream_contract(self):
  values=[(dict(model='m',context=None),0x80001203),
   (dict(model='..',context={'messages':[{'role':'tool'}]},max_tokens=0),0x8000121c),
   (dict(model='..',context={},max_tokens=0),0x80001231),
   (dict(model='m',context={},max_tokens=0,temperature=2.0),0x80001232),
   (dict(model='m',context={},temperature=2.0,extra={'unknown':True}),0x80001233)]
  for value,code in values:
   for writing in [False,True]:self.raw_call(request_wire(value),1,writing,(0,0,0),code)
   if self.reference.body.oracle and code!=0x80001203:
    observed=body.original.observe(self.reference.body.oracle,dict(request=value,streaming=True));self.assertEqual(observed,dict(ok=False,error=error(code)));type(self).live+=2
  buffers=self.reference.input_case(base());_,out=self.raw_call(buffers,1,False,expected=0)
  meta=struct.unpack('<8I',out[2][:32]);limits=[meta[1],meta[2],32]
  for index,limit in enumerate(limits):
   short=range(limit) if index else sorted({0,1,limit//2,limit-1})
   for capacity in short:
    caps=limits.copy();caps[index]=capacity;self.raw_call(buffers,1,True,tuple(caps),SMALL)
  for cap in range(32):self.raw_call(buffers,1,False,(0,0,cap),SMALL)
  self.raw_call(buffers,1,True,tuple(limits),0)
  for streaming in [2,0x7fffffff,0xffffffff]:
   for writing in [False,True]:self.raw_call(buffers,streaming,writing,(0,0,0),BAD)
 def test_04_selected_subtree_unaligned_and_foreign_guards(self):
  from value_forest_fixture import Forest
  value=body.complete_request(base());value['context']={'messages':[message('assistant',None,tool_calls=[call(arguments={'a':[1,1.0],'z':-0.0})])],'tools':[tool()]}
  forest=Forest();forest.add({'unused':['before']});container=forest.add({'before':None,'request':value,'tail':'after'})
  nodes,pool=forest.wire();root=admission.node_at(nodes,pool,container,'request');buffers=(nodes,pool,root)
  status,observed=self.execute(buffers,1);self.assertEqual(status,0)
  if self.reference.body.oracle:self.assertEqual(observed,result_view(body.original.observe(self.reference.body.oracle,dict(request=value,streaming=True))));type(self).live+=2
  _,reference=self.raw_call(buffers,1,True);sizes=[4096,2080,47]
  for offset in range(1,8):
   ins=[Buffer(FILL*offset+raw) for raw in buffers[:2]];outs=[Buffer(FILL*offset+FILL*cap) for cap in sizes];args=[]
   for b,raw in zip(ins,buffers[:2]):args.extend([C.c_void_p(b.ptr.value+offset),len(raw)])
   args.extend([root,1])
   for b,cap in zip(outs,sizes):args.extend([C.c_void_p(b.ptr.value+offset),cap])
   self.assertEqual(self.lib.pc_bedrock_prepare_write(*args),0);type(self).native_calls+=1
   for b,want in zip(outs,reference):self.assertEqual(b.bytes(),FILL*offset+want);b.assert_canaries()
   for b,raw in zip(ins,buffers[:2]):self.assertEqual(b.bytes(),FILL*offset+raw);b.assert_canaries()
  for bad,wanted in [((b'',b'',0),0x80001202),((b'x',b'',0),0x80001201),((nodes,pool,len(nodes)//48),0x80001202),((nodes,pool,0xffffffff),0x80001202)]:
   for writing in [False,True]:self.raw_call(bad,1,writing,expected=wanted)
  for writing in [False,True]:
   n,p=Buffer(nodes),Buffer(pool);outs=[Buffer(size,fill=0xa5) for size in sizes];a=arguments([n,p])+[root,1]+arguments(outs if writing else outs[-1:]);fn=self.lib.pc_bedrock_prepare_write if writing else self.lib.pc_bedrock_prepare_size
   for index in [0,2]+([6,8,10] if writing else [6]):
    for pointer,extent,code in [(1,MAX+1,1),(0,1,2),((1<<64)-8,16,3)]:
     changed=a.copy();changed[index:index+2]=[C.c_void_p(pointer),extent];self.assertEqual(fn(*changed),code<<32);type(self).native_calls+=1
   for b in [n,p]:
    changed=a.copy();changed[6:8]=[b.ptr,b.size];self.assertEqual(fn(*changed),4<<32);type(self).native_calls+=1
   if writing:
    for index in [8,10]:
     changed=a.copy();changed[index:index+2]=[outs[0].ptr,outs[0].size];self.assertEqual(fn(*changed),4<<32);type(self).native_calls+=1
   for b in outs:self.assertEqual(b.bytes(),FILL*b.size);b.assert_canaries()
 def test_05_context_body_and_final_json_profiles(self):
  buffers=self.reference.input_case(base());nodes,pool,root=buffers
  padded=(nodes,pool+b'\xff'*(MAX-len(pool)),root)
  for writing in [False,True]:self.raw_call(padded,1,writing,(0,0,0),LIMIT)
  value=dict(model='m',context={'messages':[message('assistant',[dict(type='bedrock_redacted',data=[255])])]})
  nodes,pool,root=request_wire(value);padded=(nodes,pool+b'\xff'*(MAX-len(pool)),root)
  for writing in [False,True]:self.raw_call(padded,1,writing,(0,0,0),LIMIT)
  value=dict(model='m',context={'messages':[message('user','x')]});status,reference=self.execute(request_wire(value),1);self.assertEqual(status,0)
  self.assertEqual(reference['body_json'].count('"text":"x"'),1);overhead=len(reference['body_json'].encode())-1
  for size in [MAX,MAX+1]:
   count,remainder=divmod(size-overhead,6);text='\x00'*count+'x'*remainder
   current=copy.deepcopy(value);current['context']['messages'][0]['content']=text
   expected=reference['body_json'].replace('"text":"x"','"text":'+json.dumps(text,ensure_ascii=False,separators=(',',':')))
   self.assertEqual(len(expected.encode()),size);buffers=request_wire(current)
   if size==MAX:
    status,observed=self.execute(buffers,1);self.assertEqual(status,0);self.assertEqual(observed['body_json'],expected)
   else:
    for writing in [False,True]:self.raw_call(buffers,1,writing,(0,0,0),LIMIT)
   if self.reference.body.oracle:
    original=body.original.observe(self.reference.body.oracle,dict(request=current,streaming=True));self.assertTrue(original['ok']);self.assertEqual(original['body_json'],expected);type(self).live+=2
 def test_06_independent_exact_classifier_differential(self):
  hepta=os.environ.get('PIPECAT_HEPTA_ROOT');self.assertTrue(hepta,'classifier qualification requires the pinned compiler root')
  with tempfile.TemporaryDirectory(prefix='prepare-classifiers-') as directory:
   root=Path(directory);report=root/'report.json'
   command=[sys.executable,'-B',str(HIA_ROOT/'tests/review_bedrock_prepare_names.py'),'--hepta',hepta,'--output',str(root/'build'),'--report',str(report),'--replacement',str(HIA_ROOT/'services/bedrock_prepare.hia')]
   try:result=subprocess.run(command,capture_output=True,text=True,timeout=120)
   except subprocess.TimeoutExpired as exc:
    details=(exc.stderr or b'')
    if isinstance(details,bytes):details=details.decode('utf-8',errors='replace')
    self.fail('classifier review exceeded the unchanged 120 second deadline; last progress:\n'+details)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout)
   value=json.loads(report.read_text());self.assertEqual(value['status'],'PASS');self.assertEqual(value['semantic_cases']['cases'],182938);self.assertEqual(value['invalid_span_controls']['calls'],192)
   self.assertEqual(value['invalid_span_controls']['non_dumpable_children'],192);self.assertTrue(value['invalid_span_controls']['parent_dump_policy_unchanged'])
   for path,wanted in value['sources'].items():self.assertEqual(hashlib.sha256(Path(path).read_bytes()).hexdigest(),wanted)
   type(self).names_review={key:value[key] for key in ['semantic_cases','invalid_span_controls']}
 def test_07_checked_composition_and_constant_controls(self):
  sys.path.insert(0,str(HIA_ROOT/'services'));import generate_bedrock_prepare as generator
  material,inputs=generator.input_material();receipt=self.lib.hia_receipt;composition=receipt['composition'];plan=json.loads(material)
  self.assertEqual((composition['final_function_count'],composition['final_core_nodes'],composition['final_core_bytes']),(217,260297,2432333))
  self.assertEqual(hashlib.sha256(material).hexdigest(),composition['material_sha256']);self.assertEqual(receipt['inputs'],inputs)
  self.assertEqual(composition['function_inventory'],plan['function_inventory']);self.assertEqual(composition['selected_functions'],plan['selected_functions'])
  self.assertEqual(receipt['core_sha256'],composition['final_core_sha256']);self.assertLessEqual(composition['final_core_nodes'],262144)
  for key in ['every_patch_whole_core_verified','final_whole_core_verified','original_and_transformed_units_verified','private_parser_grants_no_admission','compiler_limits_unchanged']:self.assertTrue(composition[key])
  self.assertFalse(composition['native_module_graph_used']);self.assertFalse(composition['production_runtime_host_calls'])
  for patch in composition['patches']:self.assertLessEqual(patch['edits'],64);self.assertTrue(patch['claims']['whole_module_rechecked'])
  with tempfile.TemporaryDirectory(prefix='prepare-constant-review-') as directory:
   report=Path(directory)/'report.json';hepta=os.environ.get('PIPECAT_HEPTA_ROOT');self.assertTrue(hepta)
   command=[sys.executable,'-B',str(HIA_ROOT/'tests/review_bedrock_prepare_constants.py'),'--hepta',hepta,'--report',str(report)]
   result=subprocess.run(command,capture_output=True,text=True,timeout=90);self.assertEqual(result.returncode,0,result.stderr or result.stdout)
   review=json.loads(report.read_text());self.assertEqual(review['status'],'PASS')
  with tempfile.TemporaryDirectory(prefix='prepare-plan-') as directory:
   target=Path(directory);names={row['path'] for row in plan['generator_inputs']}
   for row in plan['source_inputs']:names.update([row['module']+'.hia',row['module']+'.abi.json'])
   names.add('services/bedrock_prepare.inputs.json')
   for name in names:
    path=target/name;path.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(HIA_ROOT/name,path)
   self.assertEqual(generator.input_material(target),(material,inputs))
   path=target/'services/bedrock_prepare.inputs.json';original=path.read_bytes();changed=copy.deepcopy(plan);changed['selected_functions'].pop();path.write_bytes(generator.wire(changed))
   with self.assertRaises(ValueError):generator.input_material(target)
   path.write_bytes(original)
   for name in ['services/bedrock_prepare_constants.py','services/generate_context_value.py']:
    path=target/name;original=path.read_bytes();path.write_bytes(original+b'\n')
    with self.assertRaises(ValueError):generator.input_material(target)
    path.write_bytes(original)
   path=target/'services/bedrock_prepare.hia';original=path.read_bytes();path.write_bytes(original.replace(b'"function":"pc_bedrock_admission_size"',b'"function":"missing_function"',1))
   with self.assertRaises(ValueError):generator.input_material(target)
   path.write_bytes(original)
   path=target/'protocol/value_forest.hia';original=path.read_bytes();path.unlink();path.symlink_to(HIA_ROOT/'protocol/value_forest.hia')
   with self.assertRaises(ValueError):generator.input_material(target)
  result=subprocess.run([sys.executable,'-B',str(HIA_ROOT/'services/generate_bedrock_prepare.py'),'--check'],capture_output=True,text=True,timeout=30);self.assertEqual(result.returncode,0,result.stderr)
  claims=receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for key in ['fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used']:self.assertFalse(claims[key])
 def test_08_every_allocation_failure_erases_all_private_owners(self):
  compiler=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(compiler)
  with tempfile.TemporaryDirectory(prefix='prepare-alloc-') as directory:
   source,library=Path(directory)/'alloc.c',Path(directory)/'alloc.so';source.write_text(ALLOCATOR_C)
   subprocess.run([compiler,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],capture_output=True,text=True,check=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=120)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout);value=json.loads(result.stdout);type(self).allocation=value
   self.assertEqual(value['status'],'PASS');self.assertGreater(value['fault_cases'],500);self.assertGreater(value['maximum_live'],7)

 def test_09_all_original_context_settings_and_adapter_error_domains(self):
  import context_value_cases as cv
  import test_bedrock_settings_native as settings_test
  import bedrock_settings_cases as settings_cases
  selected={}
  for (label,value),row in zip(cv.cases(),context_value.fixture()['observations'],strict=True):
   if row['schema_status']==0 and row['validation'] and row['validation'] not in selected:selected[row['validation']]=value
  self.assertEqual(set(selected),set(body.CONTEXT_ERRORS))
  for code,value in selected.items():
   buffers=request_wire(dict(model='..',context=value,max_tokens=0))
   for writing in [False,True]:self.raw_call(buffers,1,writing,(0,0,0),code+0x700)
  rows=settings_cases.cases();selected={}
  for case,row in zip(rows,settings_test.fixture(rows)['results'],strict=True):
   if not row['ok'] and row['error'] not in selected:selected[row['error']]=case
  self.assertEqual(set(selected),set(body.SETTING_ERRORS.values()));codes={text:code for code,text in body.SETTING_ERRORS.items()}
  for text,case in selected.items():
   buffers=self.reference.input_case(case)
   for writing in [False,True]:self.raw_call(buffers,1,writing,(0,0,0),codes[text]+0x720)
   if self.reference.body.oracle:self.assertEqual(body.original.observe(self.reference.body.oracle,dict(case,streaming=True)),dict(ok=False,error=text));type(self).live+=2
  selected={};codes={text:code for code,text in body.ADAPTER_ERRORS.items()}
  for (label,case),row in zip(cases(),body.fixture()['observations'],strict=True):
   result=row['result']
   if not result['ok'] and result['error'] in codes and result['error'] not in selected and not admission.exclusion(case):selected[result['error']]=case
  self.assertEqual(set(selected),set(codes))
  for text,case in selected.items():
   buffers=self.reference.input_case(case)
   for writing in [False,True]:self.raw_call(buffers,int(case['streaming']),writing,(0,0,0),codes[text])

ALLOCATOR_C=context_value.allocator_source()+r'''
typedef uint64_t (*SZ)(void*,uint64_t,void*,uint64_t,uint32_t,uint32_t,void*,uint64_t);
typedef uint64_t (*WR)(void*,uint64_t,void*,uint64_t,uint32_t,uint32_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
uint64_t prepare_fault(void *fn,const uint64_t *a,uint64_t writing,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;uint64_t result;
 if(writing)result=((WR)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(uint32_t)a[5],(void*)(uintptr_t)a[6],a[7],(void*)(uintptr_t)a[8],a[9],(void*)(uintptr_t)a[10],a[11]);
 else result=((SZ)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(uint32_t)a[5],(void*)(uintptr_t)a[10],a[11]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''

def allocation_probe():
 lib=load_module('services/bedrock_prepare');fault=C.CDLL(None).prepare_fault
 fault.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fault.restype=C.c_uint64
 values=[None,{},True,dict(model='m',context=None),dict(model='m',context={}),body.complete_request(base()),
  dict(model='m',context={'messages':[message('assistant',[dict(type='bedrock_redacted',data=[0,255])])]}),
  dict(model='m',context={'messages':[{'role':'tool'}]}),dict(model='..',context={}),
  dict(model='m',context={},max_tokens=0),dict(model='m',context={},temperature=2.0),
  dict(model='m',context={},extra={'unknown':True}),
  dict(model='m',context={'messages':[message('assistant',None,tool_calls=[call()]),message('tool','{"a":1,"a":2}',tool_call_id='call-1')],'tools':[tool()]}),
  dict(model='m',context={'messages':[message('assistant',[dict(type='bedrock_reasoning',text='secret',signature='sig')])]},system_instruction='private'),
  dict(model='m',context={'messages':[message('user','\x00'*(MAX//6))]})]
 chosen=set()
 for (label,case),row in zip(cases(),body.fixture()['observations'],strict=True):
  observed=row['result']
  if not observed['ok'] and observed['error'] in body.ADAPTER_ERRORS.values() and observed['error'] not in chosen and not admission.exclusion(case):
   values.append(body.complete_request(case));chosen.add(observed['error'])
 samples=[request_wire(value) for value in values]
 nodes,pool,root=samples[5];samples.append((nodes,pool+b'\xff'*(MAX-len(pool)),root))
 nodes,pool,root=samples[6];samples.append((nodes,pool+b'\xff'*(MAX-len(pool)),root))
 samples.extend([(b'',b'',0),(b'x',b'',0),(samples[5][0],samples[5][1],0xffffffff)])
 paths=faults=peak=0
 for nodes,pool,root in samples:
  for streaming in [0,1]:
   for writing in [False,True]:
    for small in [False,True]:
     n,p=Buffer(nodes),Buffer(pool);out,model,meta=Buffer(4096,fill=0xa5),Buffer(2048,fill=0xa5),Buffer(0 if small else 32,fill=0xa5)
     args=(C.c_uint64*12)(n.ptr.value,n.size,p.ptr.value,p.size,root,streaming,out.ptr.value,out.size,model.ptr.value,model.size,meta.ptr.value,meta.size)
     stats=(C.c_uint64*6)();outputs=[out,model,meta];before=[b.bytes() for b in outputs]
     fn=C.cast(lib.pc_bedrock_prepare_write if writing else lib.pc_bedrock_prepare_size,C.c_void_p)
     status=fault(fn,args,int(writing),0,stats);requests=stats[0];paths+=1;peak=max(peak,stats[5])
     assert stats[1]==stats[2] and stats[3]==stats[4]==0,(streaming,writing,hex(status),list(stats))
     if status:assert [b.bytes() for b in outputs]==before
     for failure in range(1,requests+1):
      for b in outputs:C.memset(b.ptr,0xa5,b.size)
      status=fault(fn,args,int(writing),failure,stats);faults+=1
      assert status==ALLOC,(streaming,writing,failure,hex(status),list(stats))
      assert [b.bytes() for b in outputs]==before
      assert stats[1]==stats[2] and stats[3]==stats[4]==0,(streaming,writing,failure,list(stats))
      assert (n.bytes(),p.bytes())==(nodes,pool)
      for b in [n,p]+outputs:b.assert_canaries()
 print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults,maximum_live=peak,live_owners=0,dirty_frees=0,body_error_classes=len(chosen))),flush=True)

if __name__=='__main__':
 if len(sys.argv)==2 and sys.argv[1]=='--allocation-probe':allocation_probe()
 else:unittest.main()
