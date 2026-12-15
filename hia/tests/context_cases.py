"""Deterministic typed inputs; original Rust supplies semantic observations."""
from __future__ import annotations
import copy,random,struct
from context_fixture import wire,ROLES,MAX
def part(kind,**kw):return dict(type=kind,**kw)
def message(role='assistant',content=None,calls=None,**kw):return dict(role=role,content=content,tool_calls=[] if calls is None else calls,**kw)
def call(id='x',name='x',arguments=None):return dict(id=id,name=name,arguments={} if arguments is None else arguments)
def metadata(id='x',signature=None):return part('gemini_tool_metadata',tool_call_id=id,signature=signature)
def variants():
 return [part('bedrock_reasoning',text='think',signature='sig'),part('bedrock_redacted',data=[0,255,128]),part('gemini_text',text='think',signature='sig',thought=False,incomplete=False),metadata(),part('text',text=''),part('image_url',url='not a URL'),part('image_url_detailed',url='u',detail='arbitrary'),part('input_audio',data='not base64',format='anything'),part('file',data='x',mime_type='x',filename='x'),part('thinking',text='think',signature='sig'),part('refusal',text='no'),part('inline_data',mime_type='x',data='x')]
def deep(depth):
 v=0
 for _ in range(depth):v=[v]
 return v
def groups():
 rows=[('empty',{}),('empty-tools',{'tools':[]})]
 for choice in [None,'auto','none','required',{'function':''},{'function':'missing'}]:rows.append(('choice-'+str(len(rows)),dict(tool_choice=choice)))
 for role in ROLES:
  for content in [None,'',[],[part('text',text='anything')]]:
   for identity in [None,'','some-call']:rows.append(('ordinary-'+str(len(rows)),dict(messages=[message(role,content,tool_call_id=identity)])))
 for role in ROLES:
  for p in variants():
   calls=[call()] if p['type']=='gemini_tool_metadata' else []
   rows.append(('part-role-'+str(len(rows)),dict(messages=[message(role,[p],calls,tool_call_id='x')])))
 for text in ['','x','中文😀','\x00\n ','e\u0301','é','\u200d','\U00010000','\ue000']:
  for role in ROLES:rows.append(('call-identity-'+str(len(rows)),dict(messages=[message(role,None,[call(text,text,{text:[0,False,None,-0.0]})],tool_call_id=text)])))
 for v in [None,True,0,-0.0,'',[],[{}],{}, {'a':[1,False,None]}]:
  rows.append(('call-argument-'+str(len(rows)),dict(messages=[message(calls=[dict(id='x',name='x',arguments=v)])])))
  for name in ['', 'x']:rows.append(('tool-schema-'+str(len(rows)),dict(tools=[dict(name=name,description='',parameters=v)])))
 for missing in ['id','name']:
  c=call();c[missing]='';rows.append(('call-empty-'+missing,dict(messages=[message(calls=[c])])))
 for same_message in [True,False]:
  for duplicate in [True,False]:
   a,b=call('a'),call('a' if duplicate else 'b')
   rows.append(('duplicate-'+str(len(rows)),dict(messages=[message(calls=[a,b])] if same_message else [message(calls=[a]),message('user','reply'),message(calls=[b])])))
 for names in [[],[''],['a'],['a','a'],['é','e\u0301'],['a','b','a']]:rows.append(('tool-names-'+str(len(rows)),dict(tools=[dict(name=n,description='',parameters={}) for n in names])))
 rows.append(('many-distinct-calls',dict(messages=[message(calls=[call(str(i),'name') for i in range(257)])])))
 yield 'directed',rows
 rows=[]
 for kind in ['bedrock_reasoning','thinking','gemini_text']:
  for sig in [None,'','s','\x00','😀']:
   for role in ROLES:
    for thought,incomplete in [(False,False),(False,True),(True,False),(True,True)] if kind=='gemini_text' else [(False,False)]:
     p=part(kind,text='',signature=sig)
     if kind=='gemini_text':p.update(thought=thought,incomplete=incomplete)
     for calls in [[],[call('',arguments={})]]:rows.append(('signed-'+str(len(rows)),dict(messages=[message(role,[p],calls)])))
 for role in ROLES:
  for data in [[],[0],[255,0,128]]:rows.append(('redacted-'+str(len(rows)),dict(messages=[message(role,[part('bedrock_redacted',data=data)])])))
 for role in ROLES:
  for sig in [None,'','s']:
   for ids in [[],['x'],['other'],['x','x'],['x','y']]:
    for count in [1,2]:rows.append(('bookmark-'+str(len(rows)),dict(messages=[message(role,[metadata(signature=sig)]*count,[call(i) for i in ids])])) )
 for kind in ['file','bedrock_reasoning','thinking']:
  for optional in [None,'','name']:
   p=part(kind,data='',mime_type='',filename=optional) if kind=='file' else part(kind,text='',signature=optional)
   rows.append(('option-'+str(len(rows)),dict(messages=[message(content=[p])])) )
 yield 'signed-history',rows
 rows=[]
 for depth in [0,1,2,126,127,128,129,130,256]:
  for role in ['assistant','user']:
   for sig in [None,'']:
    for wrapped in [False,True]:
     v=deep(depth);v={'a':v} if wrapped else v
     rows.append(('depth-'+str(len(rows)),dict(messages=[message(role,[metadata(signature=sig)],[dict(id='x',name='x',arguments=v)])])))
 rows.append(('unbookmarked-deep-object',dict(messages=[message(calls=[call(arguments={'a':deep(256)})])])) )
 bad=[message('tool'),message('user',calls=[call()]),message(content=[part('thinking',text='',signature='')]),message(content=[metadata()]),message(calls=[call('')])]
 for a in bad:
  for b in bad:rows.append(('first-error-'+str(len(rows)),dict(messages=[a,b],tools=[dict(name='',description='',parameters=0)])))
 yield 'depth-and-order',rows
 rows=[];huge='x'*MAX
 for kind in ['bedrock_reasoning','bedrock_redacted','gemini_text','thinking']:
  p=part(kind,data=[120]*MAX) if kind=='bedrock_redacted' else part(kind,text=huge,signature=None)
  if kind=='gemini_text':p.update(thought=False,incomplete=False)
  for copies in [7,8,9]:
   rows.append(('history-'+kind+'-'+str(copies),dict(messages=[message(content=[p]*copies)])))
   rows.append(('history-messages-'+kind+'-'+str(copies),dict(messages=[message(content=[p]) for _ in range(copies)])))
 for kind in ['bedrock_reasoning','gemini_text','thinking']:
  for length in [MAX-1,MAX]:
   p=part(kind,text='',signature='x'*length)
   if kind=='gemini_text':p.update(thought=False,incomplete=False)
   rows.append(('signature-boundary-'+kind+'-'+str(length),dict(messages=[message(content=[p])])) )
 prefix=message(content=[part('thinking',text=huge,signature=None)]*8)
 for arguments in [{'x':deep(129)},{'a':0,'z':deep(129)},{'x':deep(127)}]:rows.append(('return-error-order-'+str(len(rows)),dict(messages=[prefix,message(content=[metadata(signature='')],calls=[call(arguments=arguments)])])))
 for copies in [7,8,9]:
  arguments={'x':['x'*(MAX-128)]*copies}
  rows.append(('argument-history-'+str(copies),dict(messages=[message(content=[metadata()],calls=[call(arguments=arguments)])])))
 for leaf in [None,False,0,1.0,[],{},'x']:rows.append(('argument-variants-'+str(len(rows)),dict(messages=[message(content=[metadata()],calls=[dict(id='x',name='x',arguments=leaf)])])))
 yield 'byte-boundaries',rows
 rng=random.Random(0x43545856414c4944);rows=[]
 for i in range(2048):
  messages=[]
  for _ in range(rng.randrange(5)):
   role=rng.choice(ROLES);parts=[]
   for _ in range(rng.randrange(4)):
    p=copy.deepcopy(rng.choice(variants()))
    if 'signature' in p:p['signature']=rng.choice([None,'','s'])
    if p['type']=='gemini_text':p['thought']=bool(rng.getrandbits(1));p['incomplete']=bool(rng.getrandbits(1))
    if p['type']=='bedrock_redacted' and rng.getrandbits(1):p['data']=[]
    parts.append(p)
   calls=[dict(id=rng.choice(['','x','y','中文']),name=rng.choice(['','x','n']),arguments=rng.choice([{},[],0,False,{'x':[1,'q',None]}])) for _ in range(rng.randrange(3))]
   messages.append(message(role,rng.choice([None,'',parts]),calls,tool_call_id=rng.choice([None,'','x'])))
  c=dict(messages=messages)
  if rng.getrandbits(1):c['tools']=[dict(name=rng.choice(['','x','y']),description='',parameters=rng.choice([{},[],None,{'type':'object'}])) for _ in range(rng.randrange(3))]
  rows.append(('seeded-'+str(i),c))
 yield 'seeded-contexts',rows
def input_update(h,label,buffers):
 raw=label.encode();h.update(struct.pack('<Q',len(raw)));h.update(raw)
 for b in buffers:h.update(struct.pack('<Q',len(b)));h.update(b)
def output_update(h,status):h.update(struct.pack('<Q',status))
