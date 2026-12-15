"""Original Context policy, full typed admission and immutable native execution."""
from __future__ import annotations
import ctypes as C,hashlib,json,os,struct,subprocess,sys,unittest
from pathlib import Path
from native import Buffer,HIA_ROOT,load_module
from context_fixture import wire,field,MAGIC,MAX
from context_cases import groups,input_update,output_update,part,message,call,metadata,deep
from generate_context_original import execute as original_execute
import build_context_oracle as original
HERE=Path(__file__).resolve().parent
BAD_LAYOUT,BAD_FOREST=0x80000b01,0x80000b02
def controls():
 fixture=json.loads((HERE/'data/context_original.json').read_text())
 original.validate_receipt(fixture['receipt'])
 if fixture['schema']!='pipecat.hia.context-fixture.v1':raise AssertionError('unknown original Context fixture')
 for key,name in [('cases_sha256','context_cases.py'),('fixture_builder_sha256','context_fixture.py'),('forest_builder_sha256','value_forest_fixture.py'),('recorder_sha256','generate_context_original.py')]:
  if fixture[key]!=original.digest(HERE/name):raise AssertionError('Context fixture inputs changed: '+name)
 return fixture
class ContextTests(unittest.TestCase):
 @classmethod
 def setUpClass(cls):
  cls.lib=load_module('services/context');cls.fixture=controls();path=os.environ.get('PIPECAT_CONTEXT_ORACLE');cls.oracle=original.load(path) if path else None;cls.retained=cls.live=0
 @classmethod
 def tearDownClass(cls):print(json.dumps(dict(context_retained=cls.retained,context_live_original=cls.live,live_original=bool(cls.oracle))),flush=True)
 def execute(self,buffers,expected=None):
  owned=[Buffer(b) for b in buffers];args=[x for b in owned for x in (b.ptr,b.size)];result=self.lib.pc_context_validate(*args)
  for b,raw in zip(owned,buffers):self.assertEqual(b.bytes(),raw);b.assert_canaries()
  if expected is not None:self.assertEqual(result,expected)
  return result
 def test_01_complete_original_transcripts_and_live_calls(self):
  statuses=set();total=0
  for (name,rows),expected in zip(groups(),self.fixture['groups'],strict=True):
   self.assertEqual(name,expected['name']);ih,oh=hashlib.sha256(),hashlib.sha256()
   for label,context in rows:
    buffers=wire(context);input_update(ih,label,buffers);result=self.execute(buffers);output_update(oh,result);statuses.add(result);total+=1;type(self).retained+=1
    if self.oracle:
     self.assertEqual(result,original_execute(self.oracle,buffers),(name,label));type(self).live+=1
   self.assertEqual(len(rows),expected['cases']);self.assertEqual(ih.hexdigest(),expected['input_sha256']);self.assertEqual(oh.hexdigest(),expected['output_sha256'],name)
  self.assertEqual(total,self.fixture['total_original_calls']);self.assertEqual(statuses,{0,*range(0x80000b10,0x80000b21)})
 def test_02_independent_semantic_boundaries_and_precedence(self):
  cases=[({},0),({'tool_choice':{'function':'not declared'},'tools':[]},0),
   (dict(messages=[message('tool')]),0x80000b1c),
   (dict(messages=[message('user',calls=[call()])]),0x80000b1d),
   (dict(messages=[message(content=[metadata(signature='')])]),0x80000b14),
   (dict(messages=[message('user',[part('thinking',text='',signature='')])]),0x80000b18),
   (dict(messages=[message('user',[part('thinking',text='',signature=None)])]),0x80000b1a),
   (dict(messages=[message('assistant',[part('input_audio',data='',format='')])]),0x80000b1b),
   (dict(messages=[message(calls=[call('x'),call('x')])]),0x80000b1f),
   (dict(messages=[message(calls=[call('x'),call('x','')])]),0x80000b1e),
   (dict(messages=[message('assistant',[metadata()],calls=[call(arguments={'x':deep(127)})])]),0),
   (dict(messages=[message('assistant',[metadata()],calls=[call(arguments={'x':deep(128)})])]),0x80000b15),
   (dict(messages=[message('user',[metadata(signature='')],calls=[call(arguments={'x':deep(128)})])]),0x80000b15)]
  for c,expected in cases:self.execute(wire(c),expected)
 def test_03_header_extents_partitions_and_all_truncations(self):
  buffers=wire(dict(messages=[message(content=[part('text',text='x')],calls=[call()]),message('user','x')],tools=[dict(name='x',description='',parameters={})]))
  d,p,n,s=buffers
  for length in range(len(d)):self.execute((d[:length],p,n,s),BAD_LAYOUT)
  self.execute((d+b'\0',p,n,s),BAD_LAYOUT)
  for offset,value in [(0,0),(4,0xffffffff),(8,0xffffffff),(12,0xffffffff),(16,0xffffffff),(20,2),(24,5),(36,1),(60,1),
   (64,5),(68,3),(64+16,1),(64+20,2),(64+24,1),(64+28,2),(64+32,2),(64+44,2),(64+56,1),(64+60,1),
   (128+16,0),(128+24,0)]:self.execute(field(buffers,offset,value),BAD_LAYOUT)
  self.execute(field(buffers,20,0),BAD_LAYOUT)
  empty=wire({});self.execute(field(empty,28,1),BAD_LAYOUT)
 def test_04_all_part_flags_strings_and_opaque_bytes(self):
  from context_cases import variants
  for p in variants():
   buffers=wire(dict(messages=[message(content=[p],calls=[call()] if p['type']=='gemini_tool_metadata' else [])]));part_at=128
   for offset,value in [(0,12),(4,8),(8,MAX+1),(12,MAX+1),(32,1),(36,1),(40,1),(44,1)]:self.execute(field(buffers,part_at+offset,value),BAD_LAYOUT)
  good=wire(dict(messages=[message(content=[part('text',text='x')])]))
  for offset in [4,16,20,24,28]:self.execute(field(good,128+offset,1),BAD_LAYOUT)
  for p in [part('bedrock_reasoning',text='x',signature=None),part('file',data='x',mime_type='x',filename=None)]:
   b=wire(dict(messages=[message(content=[p])]))
   for offset in [24,28] if p['type']=='file' else [16,20]:self.execute(field(b,128+offset,1),BAD_LAYOUT)
  d,p,n,s=good;self.execute((d,b'\xff',n,s),BAD_LAYOUT)
  opaque=wire(dict(messages=[message(content=[part('bedrock_redacted',data=[255,128,0])])]))
  self.execute(opaque,0);self.execute((opaque[0],opaque[1]+b'\xff',opaque[2],opaque[3]),0)
  self.execute(wire(dict(messages=[message(content=[part('image_url',url='')])])),0)
 def test_05_complete_forest_admission_and_typed_references(self):
  buffers=wire(dict(messages=[message(calls=[call(arguments={'x':[1,'v']})])],tools=[dict(name='t',description='',parameters={})]))
  d,p,n,s=buffers;self.execute((d,p,n+b'\0',s),BAD_FOREST)
  changed=bytearray(n);struct.pack_into('<Q',changed,40,1);self.execute((d,p,bytes(changed),s),BAD_FOREST)
  self.execute((d,p,n,b'\xff'*len(s)),BAD_FOREST)
  mc,pc,cc=struct.unpack_from('<III',d,4);cb=64+64*mc+48*pc;tb=cb+32*cc
  for start in [cb,tb]:
   for offset,val in [(0,MAX+1),(4,MAX+1),(8,MAX+1),(12,MAX+1),(16,len(n)//48),(20,1),(24,1),(28,1)]:self.execute(field(buffers,start+offset,val),BAD_LAYOUT)
  # A selected subtree is a complete typed Value; its former parent is ignored.
  self.execute(field(buffers,cb+16,1),0x80000b1e)
  empty=wire({});self.execute((empty[0],b'',b'bad',b''),BAD_FOREST)
  self.execute((empty[0],b'\xff',b'',b'\xff'),0)
 def test_06_foreign_guards_readonly_aliasing_and_unaligned_ranges(self):
  data=wire(dict(messages=[message(content=[part('text',text='é中😀')],calls=[call()])]))
  owned=[Buffer(b) for b in data];base=[x for b in owned for x in (b.ptr,b.size)]
  for i in range(4):
   for pointer,length,status in [(C.c_void_p(1),MAX+1,1),(C.c_void_p(0),1,2),(C.c_void_p((1<<64)-8),16,3)]:
    args=base.copy();args[i*2:i*2+2]=[pointer,length];self.assertEqual(self.lib.pc_context_validate(*args),status<<32)
  for b,raw in zip(owned,data):b.assert_canaries();self.assertEqual(b.bytes(),raw)
  empty=wire({});shared=Buffer(empty[0]);zero=Buffer(b'')
  self.assertEqual(self.lib.pc_context_validate(shared.ptr,shared.size,shared.ptr,shared.size,zero.ptr,0,shared.ptr,shared.size),0)
  shared.assert_canaries()
  for offset in range(1,8):
   owned=[Buffer(b'\xa5'*offset+b) for b in data];args=[x for b,raw in zip(owned,data) for x in (C.c_void_p(b.ptr.value+offset),len(raw))]
   self.assertEqual(self.lib.pc_context_validate(*args),0)
   for b,raw in zip(owned,data):self.assertEqual(b.bytes(),b'\xa5'*offset+raw);b.assert_canaries()
 def test_07_full_descriptor_and_pool_extents(self):
  def header(mc=0,pc=0,cc=0,tc=0,present=0):return struct.pack('<16I',MAGIC,mc,pc,cc,tc,present,*([0]*10))
  def msg(**kw):
   row=[3,0,*([0]*14)]
   for key,v in kw.items():row[dict(kind=1,part_start=4,parts=5,call_start=6,calls=7)[key]]=v
   return struct.pack('<16I',*row)
  d=header(mc=16383)+msg()*16383;self.assertEqual(len(d),MAX);self.execute((d,b'',b'',b''),0)
  d=header(mc=3,pc=21840)+msg(kind=2,parts=21840)+msg(part_start=21840)*2+struct.pack('<12I',4,*([0]*11))*21840
  self.assertEqual(len(d),MAX);self.execute((d,b'',b'',b''),0)
  node=struct.pack('<8I2Q',7,0xffffffff,1,0,0,0,0,0,0,0)
  d=header(mc=1,cc=32764)+msg(calls=32764)+bytes(32764*32)
  self.assertEqual(len(d),MAX);self.execute((d,b'',node,b''),0x80000b1e)
  d=header(tc=32766,present=1)+bytes(32766*32)
  self.assertEqual(len(d),MAX);self.execute((d,b'',node,b''),0x80000b20)
  b=wire(dict(messages=[message('user','x'*MAX)]));self.assertEqual(len(b[1]),MAX);self.execute(b,0)
 def test_08_native_receipt_no_allocator_and_deterministic_generation(self):
  claims=self.lib.hia_receipt['artifacts']['shared']['claims'];self.assertTrue(claims['direct_machine_code'])
  for key in ('fallback_used','c_codegen_used','rust_codegen_used','llvm_codegen_used','assembler_used'):self.assertFalse(claims[key])
  imports=subprocess.check_output(['nm','-D',str(self.lib.hia_artifact)],text=True)
  for forbidden in ['calloc','malloc','free','memset','memcpy','memmove']:self.assertNotIn(' U '+forbidden,imports)
  subprocess.run([sys.executable,'-B',str(HIA_ROOT/'services/generate_context.py'),'--check'],check=True,capture_output=True,text=True)
if __name__=='__main__':unittest.main()
