"""Execute Value-to-Context schema extraction against original typed witnesses."""
from __future__ import annotations
import ast,copy,ctypes as C,gzip,json,os,random,shutil,struct,subprocess,sys,tempfile,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
from value_forest_fixture import Forest
from context_fixture import wire as typed_wire,KINDS
from context_value_cases import cases,wire
import context_cases
import build_context_value_oracle as original
HERE=Path(__file__).resolve().parent
MAX=1<<20
FOREST,INDEX,SCHEMA,SMALL,ALLOC,LIMIT=range(0x80000c01,0x80000c07)
FILL=0xa5

def fixture():
 return original.validate_fixture(json.loads(gzip.decompress((HERE/'data/context_value_original.json.gz').read_bytes())))

def typed_value(nodes,pool,root):
 def fields(index):return struct.unpack_from('<8IQ2I',nodes,index*48)
 stop=fields(root)[2];values={}
 for index in reversed(range(root,stop)):
  tag,parent,end,count,at,size,key,klen,bits,_,_=fields(index)
  if tag==0:value=['null']
  elif tag==1:value=['bool',bool(bits)]
  elif tag==2:value=['u',bits]
  elif tag==3:value=['i',str(bits-(1<<64))]
  elif tag==4:value=['f',bits]
  elif tag==5:value=['str',pool[at:at+size].decode()]
  else:
   children=[];current=index+1
   while current<end:
    row=fields(current);child=values.pop(current)
    children.append([pool[row[6]:row[6]+row[7]].decode(),child] if tag==7 else child);current=row[2]
   value=['obj' if tag==7 else 'arr',children]
  values[index]=value
 return values[root]

def witness(descriptors,pool,nodes,value_pool):
 header=struct.unpack_from('<16I',descriptors);magic,mc,pc,cc,tc,present,choice,at,size=header[:9]
 if magic!=0x31585443:raise AssertionError('invalid CTX1 magic')
 mb,pb,cb,tb=64,64+mc*64,64+mc*64+pc*48,64+mc*64+pc*48+cc*32
 def text(at,size):return pool[at:at+size].decode()
 def optional(flag,at,size):return text(at,size) if flag else None
 parts=[]
 for i in range(pc):
  tag,flags,a,al,b,bl,c,cl,*_=struct.unpack_from('<12I',descriptors,pb+i*48);part={'type':KINDS[tag]}
  if tag in (0,2,9):
   part.update(text=text(a,al),signature=optional(flags&1,b,bl))
   if tag==2:part.update(thought=bool(flags&2),incomplete=bool(flags&4))
  elif tag==1:part['data']=list(pool[a:a+al])
  elif tag==3:part.update(tool_call_id=text(a,al),signature=optional(flags&1,b,bl))
  elif tag in (4,10):part['text']=text(a,al)
  elif tag in (5,6):
   part['url']=text(a,al)
   if tag==6:part['detail']=text(b,bl)
  elif tag==7:part.update(data=text(a,al),format=text(b,bl))
  elif tag==8:part.update(data=text(a,al),mime_type=text(b,bl),filename=optional(flags&1,c,cl))
  elif tag==11:part.update(mime_type=text(a,al),data=text(b,bl))
  parts.append(part)
 calls=[]
 for i in range(cc):
  a,al,b,bl,index,*_=struct.unpack_from('<8I',descriptors,cb+i*32)
  calls.append(dict(id=text(a,al),name=text(b,bl),arguments=typed_value(nodes,value_pool,index)))
 messages=[]
 for i in range(mc):
  role,kind,a,al,ps,pn,cs,cn,ip,ia,il,np,na,nl,*_=struct.unpack_from('<16I',descriptors,mb+i*64)
  content=None if kind==0 else {'text':text(a,al)} if kind==1 else {'parts':parts[ps:ps+pn]}
  messages.append(dict(role=role,content=content,tool_calls=calls[cs:cs+cn],tool_call_id=optional(ip,ia,il),name=optional(np,na,nl)))
 tools=None if not present else []
 for i in range(tc):
  a,al,b,bl,index,*_=struct.unpack_from('<8I',descriptors,tb+i*32)
  tools.append(dict(name=text(a,al),description=text(b,bl),parameters=typed_value(nodes,value_pool,index)))
 choice=None if choice==0 else ['auto','none','required'][choice-1:choice] if choice<4 else ['function',text(at,size)]
 return dict(messages=messages,tools=tools,tool_choice=choice)

class ContextValueTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('services/context_value');cls.context=load_module('services/context');cls.calls=cls.retained=cls.live=0;cls.allocation=None
  path=os.environ.get('PIPECAT_CONTEXT_VALUE_ORACLE');cls.oracle=original.load(path) if path else None
 @classmethod
 def tearDownClass(cls):print(json.dumps(dict(context_value_retained=cls.retained,live_original_calls=cls.live,native_calls=cls.calls,allocation=cls.allocation)),flush=True)
 def execute(self,value=None,*,buffers=None,capacities=None,expected=None):
  nodes,pool,root=wire(value) if buffers is None else buffers;n,p=Buffer(nodes),Buffer(pool);sizing=Buffer(48,fill=FILL)
  status=self.lib.pc_context_value_size(n.ptr,n.size,p.ptr,p.size,root,sizing.ptr,sizing.size);type(self).calls+=1
  sizes=struct.unpack('<8I',sizing.bytes()[:32]) if status==0 else None
  self.assertEqual(sizing.bytes()[32:] if sizes else sizing.bytes(),b'\xa5'*(16 if sizes else 48))
  if sizes:self.assertEqual((sizes[6],sizes[7]),(root,0))
  if capacities is None:capacities=(min(MAX,sizes[0]+19),min(MAX,sizes[1]+19),47) if sizes else (89,83,47)
  d,q,m=[Buffer(x,fill=FILL) for x in capacities]
  result=self.lib.pc_context_value_extract(n.ptr,n.size,p.ptr,p.size,root,d.ptr,d.size,q.ptr,q.size,m.ptr,m.size);type(self).calls+=1
  if expected is not None:self.assertEqual(result,expected)
  if status:self.assertEqual(result,status)
  elif any(got<want for got,want in zip(capacities,[sizes[0],sizes[1],32])):self.assertEqual(result,SMALL)
  else:self.assertEqual(result,0)
  validation=self.lib.pc_context_value_validate(n.ptr,n.size,p.ptr,p.size,root);type(self).calls+=1
  if status:self.assertEqual(validation,status)
  if result:
   for buffer in (d,q,m):self.assertEqual(buffer.bytes(),b'\xa5'*buffer.size)
   observed=None
  else:
   self.assertEqual(m.bytes()[:32],sizing.bytes()[:32]);db=d.bytes()[:sizes[0]];qb=q.bytes()[:sizes[1]]
   self.assertEqual(qb[:len(pool)],pool)
   for buffer,used in ((d,sizes[0]),(q,sizes[1]),(m,32)):self.assertEqual(buffer.bytes()[used:],b'\xa5'*(buffer.size-used))
   dd,qq=Buffer(db),Buffer(qb);reference=self.context.pc_context_validate(dd.ptr,dd.size,qq.ptr,qq.size,n.ptr,n.size,p.ptr,p.size);type(self).calls+=1
   self.assertEqual(validation,reference);self.assertTrue(validation==0 or validation in range(0x80000b10,0x80000b21))
   observed=witness(db,qb,nodes,pool);dd.assert_canaries();qq.assert_canaries()
  self.assertEqual((n.bytes(),p.bytes()),(nodes,pool))
  for buffer in (n,p,sizing,d,q,m):buffer.assert_canaries()
  return dict(schema_status=result,validation=validation if status==0 else None,witness=observed)
 def test_01_original_schema_and_context_witnesses(self):
  values=fixture();rows=cases();self.assertEqual(len(rows),len(values['observations']))
  for (label,value),want in zip(rows,values['observations'],strict=True):
   self.assertEqual(label,want['label']);actual=self.execute(value)
   self.assertEqual(actual,{key:want[key] for key in actual},label);type(self).retained+=1
   if self.oracle:
    live=original.observe(self.oracle,*wire(value));type(self).live+=1+(live['schema_status']==0)
    self.assertEqual(live,actual,label)
 def test_02_independent_typed_transport_and_existing_validation(self):
  count=0
  for group,rows in context_cases.groups():
   if group=='byte-boundaries':continue
   for label,value in rows:
    if group=='seeded-contexts' and count%8:count+=1;continue
    expected=witness(*typed_wire(value));actual=self.execute(value)
    self.assertEqual(actual['schema_status'],0,(group,label));self.assertEqual(actual['witness'],expected,(group,label));count+=1
 def test_03_sequence_forms_numeric_internal_tags_and_defaults(self):
  directed=[({},[]),({'messages':[{'role':'user'}]},[[['user']]]),
   ({'messages':[{'role':'assistant','content':[{'type':'text','text':'x'}]}]}, {'messages':[[{'assistant':None},[[4,'x']]]]}),
   ({'messages':[{'role':'assistant','content':[{'type':'gemini_text','text':'x','thought':False,'signature':None}]}]}, {'messages':[['assistant',[[2,'x',False,None]]]]}),
   ({'tools':[{'name':'n','description':'d','parameters':{}}],'tool_choice':'auto'},[[],[['n','d',{}]],{'auto':None}])]
  for canonical,alternative in directed:
   actual=self.execute(alternative);self.assertEqual(actual['schema_status'],0);self.assertEqual(actual['witness'],witness(*typed_wire(canonical)))
  for value in [None,{'messages':None},{'messages':[['assistant',None,None]]},{'tool_choice':'function'},
   {'messages':[{'role':'assistant','content':[['thinking','x']]}]},
   {'messages':[{'role':'assistant','content':[[2,'x',False]]}]},
   {'messages':[{'role':'assistant','content':[{'type':'gemini_text','text':'x','thought':None}]}]},
   {'messages':[{'role':'assistant','content':[{'type':'bedrock_redacted','data':[1.0]}]}]}]:
   self.execute(value,expected=SCHEMA)
 def test_04_all_short_capacities_and_admission_precedence(self):
  examples=[{},dict(messages=[dict(role='user',content='hello')]),
   dict(messages=[dict(role='assistant',content=[dict(type='bedrock_redacted',data=[0,255])],tool_calls=[dict(id='i',name='n',arguments={})],name='')],tools=[])]
  for value in examples:
   nodes,pool,root=wire(value);n,p=Buffer(nodes),Buffer(pool);m=Buffer(32)
   self.assertEqual(self.lib.pc_context_value_size(n.ptr,n.size,p.ptr,p.size,root,m.ptr,m.size),0)
   ds,ps,*_=struct.unpack('<8I',m.bytes());caps=[ds,ps,32]
   for position,size in enumerate(caps):
    for short in range(size):
     chosen=caps.copy();chosen[position]=short;self.execute(value,capacities=chosen,expected=SMALL)
   self.execute(value,capacities=caps,expected=0)
   for short in range(32):
    out=Buffer(short,fill=FILL);self.assertEqual(self.lib.pc_context_value_size(n.ptr,n.size,p.ptr,p.size,root,out.ptr,out.size),SMALL)
    self.assertEqual(out.bytes(),b'\xa5'*short);out.assert_canaries()
  for value in [None,{'messages':None},{'messages':[{}]}]:self.execute(value,capacities=(0,0,0),expected=SCHEMA)
 def test_05_selected_subtrees_and_complete_forest_admission(self):
  value={'messages':[{'role':'user','content':'selected'}]};forest=Forest();forest.add(None);container=forest.add({'ctx':value,'z':False});forest.add('extra')
  nodes,pool=forest.wire();root=container+1
  self.assertEqual(self.execute(buffers=(nodes,pool,root))['witness'],witness(*typed_wire(value)))
  self.execute(buffers=(nodes,pool,len(nodes)//48),expected=INDEX);self.execute(buffers=(nodes,pool,0xffffffff),expected=INDEX)
  self.execute(buffers=(b'',b'',0),expected=INDEX)
  for malformed in [nodes[:-1],nodes+b'\0',nodes[:40]+b'\x01'+nodes[41:]]:
   self.execute(buffers=(malformed,pool,root),expected=FOREST)
  poisoned=bytearray(nodes);struct.pack_into('<I',poisoned,len(nodes)-48+16,len(pool));struct.pack_into('<I',poisoned,len(nodes)-48+20,1)
  self.execute(buffers=(bytes(poisoned),pool+b'\xff',root),expected=FOREST)
 def test_06_shared_pool_history_and_output_profile(self):
  huge='x'*(MAX-512)
  for copies in (8,9):
   value={'messages':[{'role':'assistant','content':[{'type':'thinking','text':huge,'signature':None}]*copies}]}
   result=self.execute(value);self.assertEqual(result['schema_status'],0);self.assertEqual(result['validation'],0 if copies==8 else 0x80000b19)
  nodes,pool,root=wire({});self.execute(buffers=(nodes,pool+b'\xa5'*(MAX-len(pool)),root),capacities=(64,MAX,32),expected=0)
  value={'messages':[{'role':'assistant','content':[{'type':'bedrock_redacted','data':[255]}]}]};nodes,pool,root=wire(value)
  self.execute(buffers=(nodes,pool+b'\xa5'*(MAX-1-len(pool)),root),capacities=(176,MAX,32),expected=0)
  self.execute(buffers=(nodes,pool+b'\xa5'*(MAX-len(pool)),root),capacities=(0,0,0),expected=LIMIT)
 def test_07_foreign_ranges_and_mutable_aliases(self):
  nodes,pool,root=wire({'messages':[{'role':'user'}]});buffers=[Buffer(nodes),Buffer(pool),Buffer(256,fill=FILL),Buffer(128,fill=FILL),Buffer(48,fill=FILL)]
  n,p,d,q,m=buffers;base=[n.ptr,n.size,p.ptr,p.size,root,d.ptr,d.size,q.ptr,q.size,m.ptr,m.size];positions=[0,2,5,7,9]
  for position in positions:
   for pointer,size,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    args=base.copy();args[position:position+2]=[pointer,size];self.assertEqual(self.lib.pc_context_value_extract(*args),status<<32)
  for first in range(5):
   for second in range(first+1,5):
    if second<2:continue
    args=base.copy();args[positions[second]:positions[second]+2]=[buffers[first].ptr,buffers[first].size]
    self.assertEqual(self.lib.pc_context_value_extract(*args),4<<32)
  for position in (0,2,5):
   for pointer,size,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    args=[n.ptr,n.size,p.ptr,p.size,root,m.ptr,m.size];args[position:position+2]=[pointer,size]
    self.assertEqual(self.lib.pc_context_value_size(*args),status<<32)
    if position<5:self.assertEqual(self.lib.pc_context_value_validate(*args[:5]),status<<32)
  for b in (d,q,m):self.assertEqual(b.bytes(),b'\xa5'*b.size)
  for b in buffers:b.assert_canaries()
  nodes,pool,root=wire({});alias=Buffer(nodes)
  self.assertEqual(self.lib.pc_context_value_validate(alias.ptr,alias.size,alias.ptr,alias.size,root),0)
  self.assertEqual(alias.bytes(),nodes);alias.assert_canaries()
 def test_08_unaligned_ranges_and_empty_string_pool(self):
  value={'messages':[{'role':'assistant','content':[{'type':'bedrock_redacted','data':[0,255]}]}]};nodes,pool,root=wire(value)
  for offset in range(1,8):
   n,p=Buffer(b'\xa5'*offset+nodes),Buffer(b'\xa5'*offset+pool);m=Buffer(offset+48,fill=FILL);ptr=lambda b:C.c_void_p(b.ptr.value+offset)
   self.assertEqual(self.lib.pc_context_value_size(ptr(n),len(nodes),ptr(p),len(pool),root,ptr(m),48),0)
   ds,ps,*_=struct.unpack('<8I',m.bytes()[offset:offset+32]);d,q=Buffer(offset+ds+19,fill=FILL),Buffer(offset+ps+19,fill=FILL)
   self.assertEqual(self.lib.pc_context_value_extract(ptr(n),len(nodes),ptr(p),len(pool),root,ptr(d),ds+19,ptr(q),ps+19,ptr(m),48),0)
   self.assertEqual(witness(d.bytes()[offset:offset+ds],q.bytes()[offset:offset+ps],nodes,pool),witness(*typed_wire(value)))
   self.assertEqual(self.lib.pc_context_value_validate(ptr(n),len(nodes),ptr(p),len(pool),root),0)
   for b,used in ((d,ds),(q,ps),(m,32)):
    self.assertEqual(b.bytes()[:offset],b'\xa5'*offset);self.assertEqual(b.bytes()[offset+used:],b'\xa5'*(b.size-offset-used))
   self.assertEqual(n.bytes(),b'\xa5'*offset+nodes);self.assertEqual(p.bytes(),b'\xa5'*offset+pool)
   for b in (n,p,m,d,q):b.assert_canaries()
  nodes,pool,root=wire({});n,d,m=Buffer(nodes),Buffer(64),Buffer(32)
  self.assertEqual(self.lib.pc_context_value_extract(n.ptr,n.size,None,0,root,d.ptr,d.size,None,0,m.ptr,m.size),0)
 def test_09_generation_receipt_and_original_mutation_controls(self):
  subprocess.run([sys.executable,'-B',str(HIA_ROOT/'services/generate_context_value.py'),'--check'],check=True,capture_output=True,text=True)
  claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for key in ['fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used']:self.assertFalse(claims[key])
  values=fixture();index=next(i for i,row in enumerate(values['observations']) if row['schema_status']==0)
  def changed_fixture():
   changed=dict(values);changed['observations']=list(values['observations'])
   changed['observations'][index]=copy.deepcopy(values['observations'][index]);changed['receipt']=copy.deepcopy(values['receipt'])
   return changed
  changed=changed_fixture();changed['observations'][index]['witness']['tool_choice']=['auto']
  with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)
  changed=changed_fixture();changed['observations'][index]['validation']=0x80000b10
  with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)
  changed=changed_fixture();changed['receipt']['execution']['original_conversion_calls']+=1
  with self.assertRaisesRegex(ValueError,'observations differ'):original.validate_fixture(changed)
 def test_10_all_allocations_fail_atomically_and_erase_owners(self):
  compiler=shutil.which('cc') or shutil.which('gcc');self.assertIsNotNone(compiler)
  with tempfile.TemporaryDirectory(prefix='context-value-alloc-') as directory:
   source,library=Path(directory)/'alloc.c',Path(directory)/'alloc.so';source.write_text(ALLOCATOR_C)
   subprocess.run([compiler,'-shared','-fPIC','-O2','-Wall','-Wextra','-Werror',str(source),'-o',str(library)],check=True,capture_output=True,text=True)
   env=dict(os.environ,LD_PRELOAD=str(library),PIPECAT_HIA_BUILD_DIR=str(self.lib.hia_artifact.parents[1]))
   result=subprocess.run([sys.executable,'-B',str(Path(__file__).resolve()),'--allocation-probe'],env=env,capture_output=True,text=True,timeout=60)
   self.assertEqual(result.returncode,0,result.stderr or result.stdout);evidence=json.loads(result.stdout);type(self).allocation=evidence
   self.assertEqual(evidence['status'],'PASS');self.assertGreaterEqual(evidence['fault_cases'],35)

def allocator_source():
 for node in ast.parse((HERE/'test_aws_sigv4_native.py').read_text()).body:
  if isinstance(node,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='ALLOCATOR_C' for t in node.targets):return ast.literal_eval(node.value).split('typedef uint64_t (*F4)')[0]
 raise ValueError('test allocator source missing')
ALLOCATOR_C=allocator_source()+r'''
typedef uint64_t (*SZ)(void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t);
typedef uint64_t (*EX)(void*,uint64_t,void*,uint64_t,uint32_t,void*,uint64_t,void*,uint64_t,void*,uint64_t);
typedef uint64_t (*VA)(void*,uint64_t,void*,uint64_t,uint32_t);
uint64_t context_value_fault(void *fn,const uint64_t *a,uint64_t mode,uint64_t fail,uint64_t *stats){
 for(int i=0;i<32;i++){ptrs[i]=NULL;sizes[i]=0;}
 fail_at=fail;requests=allocated=freed=dirty=live=peak=0;armed=1;uint64_t result;
 if(mode==0)result=((SZ)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(void*)(uintptr_t)a[9],a[10]);
 else if(mode==1)result=((EX)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4],(void*)(uintptr_t)a[5],a[6],(void*)(uintptr_t)a[7],a[8],(void*)(uintptr_t)a[9],a[10]);
 else result=((VA)fn)((void*)(uintptr_t)a[0],a[1],(void*)(uintptr_t)a[2],a[3],(uint32_t)a[4]);
 armed=0;stats[0]=requests;stats[1]=allocated;stats[2]=freed;stats[3]=live;stats[4]=dirty;stats[5]=peak;return result;
}
'''
def allocation_probe():
 lib=load_module('services/context_value');fault=C.CDLL(None).context_value_fault
 fault.argtypes=[C.c_void_p,C.POINTER(C.c_uint64),C.c_uint64,C.c_uint64,C.POINTER(C.c_uint64)];fault.restype=C.c_uint64
 samples=[wire(v) for v in [{},None,{'messages':None},{'messages':[{'role':'tool'}]},
  {'messages':[{'role':'assistant','content':[{'type':'bedrock_redacted','data':[0,255]}],'tool_calls':[{'id':'i','name':'n','arguments':{}}]}]},
  {'messages':[{'role':'user','content':'secret'}],'tool_choice':{'function':'secret'}}]]
 nodes,pool,root=samples[4];samples.append((nodes,pool+b'\xa5'*(MAX-len(pool)),root));samples.append((b'',b'',0));samples.append((b'\0',b'',0))
 paths=faults=maximum=0
 for nodes,pool,root in samples:
  for mode in range(3):
   for small in (False,True):
    n,p=Buffer(nodes),Buffer(pool);d,q,m=Buffer(0 if small else 4096,fill=FILL),Buffer(4096,fill=FILL),Buffer(32,fill=FILL)
    args=(C.c_uint64*11)(n.ptr.value,n.size,p.ptr.value,p.size,root,d.ptr.value,d.size,q.ptr.value,q.size,m.ptr.value,m.size);stats=(C.c_uint64*6)()
    fn=C.cast(getattr(lib,['pc_context_value_size','pc_context_value_extract','pc_context_value_validate'][mode]),C.c_void_p)
    before=[b.bytes() for b in (d,q,m)];result=fault(fn,args,mode,0,stats);requests=stats[0];paths+=1;maximum=max(maximum,stats[5])
    assert stats[1]==stats[2] and stats[3]==stats[4]==0,(mode,result,list(stats))
    if result or mode==2:assert [b.bytes() for b in (d,q,m)]==before
    for fail in range(1,requests+1):
     for b in (d,q,m):C.memset(b.ptr,FILL,b.size)
     result=fault(fn,args,mode,fail,stats);faults+=1
     assert result==ALLOC,(mode,fail,hex(result));assert [b.bytes() for b in (d,q,m)]==before
     assert stats[1]==stats[2] and stats[3]==stats[4]==0,(mode,fail,list(stats));assert (n.bytes(),p.bytes())==(nodes,pool)
     for b in (n,p,d,q,m):b.assert_canaries()
 print(json.dumps(dict(status='PASS',paths=paths,fault_cases=faults,maximum_live=maximum,live_owners=0,dirty_frees=0)),flush=True)
if __name__=='__main__':
 if len(sys.argv)==2 and sys.argv[1]=='--allocation-probe':allocation_probe()
 else:unittest.main()
