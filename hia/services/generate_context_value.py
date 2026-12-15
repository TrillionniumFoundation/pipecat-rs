#!/usr/bin/env python3
"""Emit owned Value-to-Context schema extraction and typed validation composition."""
from pathlib import Path
import argparse,json,sys
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'protocol'))
from generate_json_number_format import F,clear
MAX=1<<20
NONE=(1<<64)-1
FOREST,INDEX,SCHEMA,SMALL,ALLOC,LIMIT=range(0x80000c01,0x80000c07)
ROLES=['system','developer','user','assistant','tool']
PARTS=['bedrock_reasoning','bedrock_redacted','gemini_text','gemini_tool_metadata','text','image_url','image_url_detailed','input_audio','file','thinking','refusal','inline_data']
FIELDS=['messages','tools','tool_choice','role','content','tool_calls','tool_call_id','name','type','text','signature','data','thought','incomplete','url','detail','format','mime_type','filename','id','arguments','description','parameters']
NAMES=sorted(set(FIELDS+ROLES+PARTS+['auto','none','required','function']))
IDS={name:i for i,name in enumerate(NAMES)}
T=['readbuf','readbuf','mutbuf','mutbuf','mutbuf','u64']
def eq(f,a,b):return f.cmp('eq',a,b)
def both(f,*a):
 value=a[0]
 for x in a[1:]:value=f.both(value,x)
 return value
def anyof(f,*a):
 value=a[0]
 for x in a[1:]:value=f.either(value,x)
 return value
def length(f,b):return f.cast(f.op('buffer.len',[b],'usize'),'u64')
def rd(f,n,i,off,width=4):return f.call('_vf_load',[n,f.cast(f.add(f.mul(i,f.c(48)),f.c(off)),'usize'),f.c(width,'usize')])
def kind(f,n,i):return f.call('_cval_kind',[n,i])
def state(f,s,off):return f.call('_cval_load',[s,f.c(off)])
def setstate(f,s,off,value):return f.call('_cval_store',[s,f.c(off),value,f.c(8)])
def put(f,s,d,at,value):return f.call('_cval_put',[s,d,at,value])
def field(f,n,p,i,ordinal,name):return f.call('_cval_field',[n,p,i,f.c(ordinal),f.c(IDS[name])])
def row(f,s,table):
 at=f.c(64)
 for j,width in enumerate([64,48,32,32][:table]):at=f.add(at,f.mul(state(f,s,48+j*8),f.c(width)))
 return f.add(at,f.mul(state(f,s,table*8),f.c([64,48,32,32][table])))
def gate(f,condition,args,types,label):
 f.br(condition,label,args,'bad',[])
 return f.block(label,types)
def error(f):f.block('bad');f.ret(f.c(SCHEMA))
def loan(f,b,mutable=False):return f.op('borrow.mut' if mutable else 'borrow.read',[b],'mutbuf' if mutable else 'readbuf')
def end(f,*vs):
 for v in vs:f.op('loan.end',[v])
def alloc(f,size):
 owner,ok=f.var(),f.var();f.lines.append('  '+owner+':buffer,'+ok+':bool = buffer.try_new('+size+')');return owner,ok
def cleanup(f,owners,status):
 for owner in owners:clear(f,owner)
 f.ret(status)
def render():
 out=['hia-asm.v1 hepta.hia.program.v8 pipecat_context_value\n']
 f=F('_cval_load',['mutbuf','u64']);b,at=f.p;value=f.c(0)
 for i in range(8):value=f.bor(value,f.shl(f.cast(f.op('buffer.load',[b,f.cast(f.add(at,f.c(i)),'usize')],'u8'),'u64'),f.c(i*8)))
 f.ret(value);out.append(f.end())
 f=F('_cval_store',['mutbuf','u64','u64','u64']);f.j('loop',*f.p,f.c(0));t=['mutbuf']+['u64']*4
 b,at,value,width,i=f.block('loop',t);f.br(f.cmp('lt',i,width),'byte',[b,at,value,width,i],'done',[])
 b,at,value,width,i=f.block('byte',t);f.op('buffer.store',[b,f.cast(f.add(at,i),'usize'),f.cast(f.shr(value,f.mul(i,f.c(8))),'u8')]);f.j('loop',b,at,value,width,f.add(i,f.c(1)))
 f.block('done');f.ret(f.c(0));out.append(f.end())
 f=F('_cval_put',['mutbuf','mutbuf','u64','u64']);s,d,at,value=f.p
 f.br(eq(f,state(f,s,40),f.c(1)),'write',[d,at,value],'done',[])
 d,at,value=f.block('write',['mutbuf','u64','u64']);f.call('_cval_store',[d,at,value,f.c(4)]);f.j('done')
 f.block('done');f.ret(f.c(0));out.append(f.end())

 f=F('_cval_name',['readbuf','u64','u64']);f.j('name0',*f.p)
 for index,name in enumerate(NAMES):
  p,at,size=f.block('name'+str(index),['readbuf','u64','u64']);nextname='name'+str(index+1)
  f.br(eq(f,size,f.c(len(name))),'bytes'+str(index),[p,at,size],nextname,[p,at,size])
  p,at,size=f.block('bytes'+str(index),['readbuf','u64','u64']);good=f.c(True,'bool')
  for j,b in enumerate(name.encode()):good=f.both(good,eq(f,f.op('buffer.load',[p,f.cast(f.add(at,f.c(j)),'usize')],'u8'),f.c(b,'u8')))
  f.br(good,'found'+str(index),[],nextname,[p,at,size]);f.block('found'+str(index));f.ret(f.c(index))
 f.block('name'+str(len(NAMES)),['readbuf','u64','u64']);f.ret(f.c(NONE));out.append(f.end())

 f=F('_cval_kind',['readbuf','u64']);n,i=f.p;f.br(eq(f,i,f.c(NONE)),'absent',[],'present',[n,i])
 n,i=f.block('present',['readbuf','u64']);f.ret(rd(f,n,i,0));f.block('absent');f.ret(f.c(NONE));out.append(f.end())
 f=F('_cval_field',['readbuf','readbuf','u64','u64','u64']);n,p,i,ordinal,want=f.p;tag=kind(f,n,i)
 f.br(anyof(f,eq(f,tag,f.c(6)),eq(f,tag,f.c(7))),'start',f.p+[tag],'absent',[])
 n,p,i,ordinal,want,tag=f.block('start',['readbuf','readbuf']+['u64']*4)
 f.j('loop',n,p,ordinal,want,tag,f.add(i,f.c(1)),rd(f,n,i,8),f.c(0));t=['readbuf','readbuf']+['u64']*6
 a=f.block('loop',t);n,p,ordinal,want,tag,i,stop,position=a;f.br(f.cmp('lt',i,stop),'match',a,'absent',[])
 a=f.block('match',t);n,p,ordinal,want,tag,i,stop,position=a
 name=f.call('_cval_name',[p,rd(f,n,i,24),rd(f,n,i,28)])
 match=anyof(f,both(f,eq(f,tag,f.c(6)),eq(f,position,ordinal)),both(f,eq(f,tag,f.c(7)),eq(f,name,want)))
 f.br(match,'found',[i],'loop',a[:5]+[rd(f,n,i,8),stop,f.add(position,f.c(1))])
 i,=f.block('found',['u64']);f.ret(i);f.block('absent');f.ret(f.c(NONE));out.append(f.end())
 f=F('_cval_struct',['readbuf','u64','u64','u64']);n,i,minimum,maximum=f.p;tag=kind(f,n,i)
 f.br(eq(f,tag,f.c(7)),'good',[],'array',f.p+[tag])
 n,i,minimum,maximum,tag=f.block('array',['readbuf']+['u64']*4)
 n,i,minimum,maximum=gate(f,eq(f,tag,f.c(6)),[n,i,minimum,maximum],['readbuf']+['u64']*3,'length')
 count=rd(f,n,i,12);f.br(both(f,f.cmp('ge',count,minimum),f.cmp('le',count,maximum)),'good',[],'bad',[])
 f.block('good');f.ret(f.c(0));error(f);out.append(f.end())

 f=F('_cval_string',['readbuf','mutbuf','mutbuf','u64','u64','u64']);n,s,d,i,at,optional=f.p;tag=kind(f,n,i)
 f.br(anyof(f,eq(f,tag,f.c(NONE)),eq(f,tag,f.c(0))),'absent',[optional],'present',[n,s,d,i,at,tag])
 optional,=f.block('absent',['u64']);f.ret(f.sel(eq(f,optional,f.c(1)),f.c(0),f.c(SCHEMA)))
 n,s,d,i,at,tag=f.block('present',['readbuf','mutbuf','mutbuf']+['u64']*3)
 n,s,d,i,at=gate(f,eq(f,tag,f.c(5)),[n,s,d,i,at],['readbuf','mutbuf','mutbuf','u64','u64'],'write')
 put(f,s,d,at,rd(f,n,i,16));put(f,s,d,f.add(at,f.c(4)),rd(f,n,i,20));f.ret(f.c(1));error(f);out.append(f.end())
 f=F('_cval_bool',['readbuf','u64','u64']);n,i,default=f.p;tag=kind(f,n,i)
 f.br(eq(f,tag,f.c(NONE)),'missing',[default],'present',[n,i,tag])
 default,=f.block('missing',['u64']);f.ret(f.sel(eq(f,default,f.c(1)),f.c(0),f.c(SCHEMA)))
 n,i,tag=f.block('present',['readbuf','u64','u64']);n,i=gate(f,eq(f,tag,f.c(1)),[n,i],['readbuf','u64'],'value');f.ret(rd(f,n,i,32,8));error(f);out.append(f.end())

 # External enums admit a string, or one map entry carrying a payload.
 f=F('_cval_external',['readbuf','readbuf','u64']);n,p,i=f.p;tag=kind(f,n,i)
 f.br(eq(f,tag,f.c(5)),'string',f.p,'object',f.p+[tag])
 n,p,i=f.block('string',['readbuf','readbuf','u64']);name=f.call('_cval_name',[p,rd(f,n,i,16),rd(f,n,i,20)]);f.ret(name)
 n,p,i,tag=f.block('object',['readbuf','readbuf','u64','u64']);f.br(eq(f,tag,f.c(7)),'count',[n,p,i],'invalid',[])
 n,p,i=f.block('count',['readbuf','readbuf','u64']);f.br(eq(f,rd(f,n,i,12),f.c(1)),'mapentry',[n,p,f.add(i,f.c(1))],'invalid',[])
 n,p,i=f.block('mapentry',['readbuf','readbuf','u64']);name=f.call('_cval_name',[p,rd(f,n,i,24),rd(f,n,i,28)])
 f.ret(f.sel(eq(f,name,f.c(NONE)),f.c(NONE),f.bor(name,f.shl(f.add(i,f.c(1)),f.c(32)))))
 f.block('invalid');f.ret(f.c(NONE));out.append(f.end())
 f=F('_cval_role',['readbuf','readbuf','u64']);n,p,i=f.p;encoded=f.call('_cval_external',f.p);payload=f.shr(encoded,f.c(32));name=f.band(encoded,f.c(0xffffffff))
 valid=f.c(False,'bool');role=f.c(SCHEMA)
 for j,text in enumerate(ROLES):isrole=eq(f,name,f.c(IDS[text]));valid=f.either(valid,isrole);role=f.sel(isrole,f.c(j),role)
 n,payload,role=gate(f,valid,[n,payload,role],['readbuf','u64','u64'],'payload')
 f.br(eq(f,payload,f.c(0)),'good',[role],'unit',[n,payload,role])
 n,payload,role=f.block('unit',['readbuf','u64','u64']);f.br(eq(f,kind(f,n,f.sub(payload,f.c(1))),f.c(0)),'good',[role],'bad',[])
 role,=f.block('good',['u64']);f.ret(role);error(f);out.append(f.end())
 emit_choices(out)
 emit_redacted(out)
 emit_parts(out)
 emit_calls_tools(out)
 emit_messages(out)
 emit_walk(out)
 emit_public(out)
 return '\n'.join(out)

def emit_choices(out):
 f=F('_cval_choice',T);n,p,s,d,q,i=f.p;tag=kind(f,n,i)
 f.br(anyof(f,eq(f,tag,f.c(NONE)),eq(f,tag,f.c(0))),'none',[],'external',f.p)
 f.block('none');f.ret(f.c(0))
 a=f.block('external',T);n,p,s,d,q,i=a;encoded=f.call('_cval_external',[n,p,i]);name=f.band(encoded,f.c(0xffffffff));payload=f.shr(encoded,f.c(32))
 choice=f.c(SCHEMA)
 for k,text in enumerate(['auto','none','required','function']):choice=f.sel(eq(f,name,f.c(IDS[text])),f.c(k+1),choice)
 a=gate(f,f.cmp('le',choice,f.c(4)),a+[choice,payload],T+['u64']*2,'payload');n,p,s,d,q,i,choice,payload=a
 f.br(eq(f,choice,f.c(4)),'function',a,'unit',a)
 a=f.block('function',T+['u64']*2);n,p,s,d,q,i,choice,payload=a
 result=f.call('_cval_string',[n,s,d,f.sub(payload,f.c(1)),f.c(28),f.c(0)])
 f.br(eq(f,result,f.c(1)),'store',[s,d,choice],'bad',[])
 a=f.block('unit',T+['u64']*2);n,p,s,d,q,i,choice,payload=a
 f.br(eq(f,payload,f.c(0)),'store',[s,d,choice],'null',[n,s,d,choice,payload])
 n,s,d,choice,payload=f.block('null',['readbuf','mutbuf','mutbuf','u64','u64'])
 f.br(eq(f,kind(f,n,f.sub(payload,f.c(1))),f.c(0)),'store',[s,d,choice],'bad',[])
 s,d,choice=f.block('store',['mutbuf','mutbuf','u64']);put(f,s,d,f.c(24),choice);f.ret(f.c(0));error(f);out.append(f.end())

def emit_redacted(out):
 t=['readbuf','mutbuf','mutbuf','mutbuf','u64','u64'];f=F('_cval_redacted',t);n,s,d,q,i,at=f.p
 a=gate(f,eq(f,kind(f,n,i),f.c(6)),f.p,t,'array');n,s,d,q,i,at=a;count=rd(f,n,i,12);pos=state(f,s,32)
 put(f,s,d,f.add(at,f.c(8)),f.sel(eq(f,count,f.c(0)),f.c(0),pos));put(f,s,d,f.add(at,f.c(12)),count)
 f.j('loop',n,s,q,f.add(i,f.c(1)),rd(f,n,i,8),pos);lt=['readbuf','mutbuf','mutbuf']+['u64']*3
 a=f.block('loop',lt);n,s,q,i,stop,pos=a;f.br(f.cmp('lt',i,stop),'element',a,'done',[s,pos])
 a=f.block('element',lt);n,s,q,i,stop,pos=a
 a=gate(f,both(f,eq(f,rd(f,n,i,0),f.c(2)),f.cmp('le',rd(f,n,i,32,8),f.c(255))),a,lt,'mode');n,s,q,i,stop,pos=a
 f.br(eq(f,state(f,s,40),f.c(1)),'write',a,'next',a)
 a=f.block('write',lt);n,s,q,i,stop,pos=a;f.op('buffer.store',[q,f.cast(pos,'usize'),f.cast(rd(f,n,i,32,8),'u8')]);f.j('next',*a)
 a=f.block('next',lt);n,s,q,i,stop,pos=a;f.j('loop',n,s,q,rd(f,n,i,8),stop,f.add(pos,f.c(1)))
 s,pos=f.block('done',['mutbuf','u64']);setstate(f,s,32,pos);f.ret(f.c(0));error(f);out.append(f.end())

def emit_parts(out):
 f=F('_cval_part',T);n,p,s,d,q,i=f.p;tagged=field(f,n,p,i,0,'type');tag=kind(f,n,tagged)
 f.br(eq(f,tag,f.c(2)),'numeric',f.p+[tagged],'text',f.p+[tagged,tag])
 a=f.block('numeric',T+['u64']);n,p,s,d,q,i,tagged=a;variant=rd(f,n,tagged,32,8)
 f.br(f.cmp('lt',variant,f.c(12)),'dispatch',a[:-1]+[variant],'bad',[])
 a=f.block('text',T+['u64']*2);n,p,s,d,q,i,tagged,tag=a
 a=gate(f,eq(f,tag,f.c(5)),a[:-1],T+['u64'],'name');n,p,s,d,q,i,tagged=a
 name=f.call('_cval_name',[p,rd(f,n,tagged,16),rd(f,n,tagged,20)]);variant=f.c(SCHEMA)
 for j,text in enumerate(PARTS):variant=f.sel(eq(f,name,f.c(IDS[text])),f.c(j),variant)
 f.j('dispatch',*a[:-1],variant)
 for j in range(12):
  label='dispatch' if j==0 else 'dispatch'+str(j)
  a=f.block(label,T+['u64']);f.br(eq(f,a[-1],f.c(j)),'part'+str(j),a[:-1],('dispatch'+str(j+1)) if j<11 else 'bad',a if j<11 else [])
 specs=[
  [('text','string',0,8),('signature','string',1,16)],
  [('data','bytes',0,8)],
  [('text','string',0,8),('thought','bool',0,2),('signature','string',1,16),('incomplete','bool',1,4)],
  [('tool_call_id','string',0,8),('signature','string',1,16)],
  [('text','string',0,8)], [('url','string',0,8)],
  [('url','string',0,8),('detail','string',0,16)],
  [('data','string',0,8),('format','string',0,16)],
  [('data','string',0,8),('mime_type','string',0,16),('filename','string',1,24)],
  [('text','string',0,8),('signature','string',1,16)],
  [('text','string',0,8)], [('mime_type','string',0,8),('data','string',0,16)],
 ]
 for j,fields in enumerate(specs):
  a=f.block('part'+str(j),T);n,p,s,d,q,i=a
  status=f.call('_cval_struct',[n,i,f.c(len(fields)+1-(j==2)),f.c(len(fields)+1)])
  a=gate(f,eq(f,status,f.c(0)),a+[f.c(0)],T+['u64'],'p'+str(j)+'_start');n,p,s,d,q,i,flags=a
  put(f,s,d,row(f,s,1),f.c(j))
  for ordinal,(name,typ,optional,target) in enumerate(fields):
   n,p,s,d,q,i,flags=a;node=field(f,n,p,i,ordinal+1,name);at=row(f,s,1)
   if typ=='bytes':result=f.call('_cval_redacted',[n,s,d,q,node,at]);condition=eq(f,result,f.c(0));nextflags=flags
   elif typ=='bool':
    result=f.call('_cval_bool',[n,node,f.c(optional)]);condition=f.cmp('lt',result,f.c(2));nextflags=f.bor(flags,f.mul(result,f.c(target)))
   else:
    result=f.call('_cval_string',[n,s,d,node,f.add(at,f.c(target)),f.c(optional)]);condition=f.cmp('lt',result,f.c(2));nextflags=f.bor(flags,result) if optional else flags
   a=gate(f,condition,a[:-1]+[nextflags],T+['u64'],'p'+str(j)+'_f'+str(ordinal))
  n,p,s,d,q,i,flags=a;put(f,s,d,f.add(row(f,s,1),f.c(4)),flags);setstate(f,s,8,f.add(state(f,s,8),f.c(1)));f.ret(f.c(0))
 error(f);out.append(f.end())

def emit_calls_tools(out):
 for table,label,fields in [(2,'call',['id','name','arguments']),(3,'tool',['name','description','parameters'])]:
  f=F('_cval_'+label,T);n,p,s,d,q,i=f.p;status=f.call('_cval_struct',[n,i,f.c(3),f.c(3)])
  a=gate(f,eq(f,status,f.c(0)),f.p,T,'struct')
  for j,name in enumerate(fields[:2]):
   n,p,s,d,q,i=a;node=field(f,n,p,i,j,name);result=f.call('_cval_string',[n,s,d,node,f.add(row(f,s,table),f.c(j*8)),f.c(0)])
   a=gate(f,eq(f,result,f.c(1)),a,T,'field'+str(j))
  n,p,s,d,q,i=a;node=field(f,n,p,i,2,fields[2]);a=gate(f,f.cmp('ne',node,f.c(NONE)),a+[node],T+['u64'],'value')
  n,p,s,d,q,i,node=a;put(f,s,d,f.add(row(f,s,table),f.c(16)),node);setstate(f,s,table*8,f.add(state(f,s,table*8),f.c(1)));f.ret(f.c(0));error(f);out.append(f.end())

def emit_messages(out):
 f=F('_cval_message',T);n,p,s,d,q,i=f.p;status=f.call('_cval_struct',[n,i,f.c(1),f.c(5)])
 a=gate(f,eq(f,status,f.c(0)),f.p,T,'role');n,p,s,d,q,i=a;role=f.call('_cval_role',[n,p,field(f,n,p,i,0,'role')])
 a=gate(f,f.cmp('lt',role,f.c(5)),a+[role],T+['u64'],'start');n,p,s,d,q,i,role=a
 put(f,s,d,row(f,s,0),role);ps,cs=state(f,s,8),state(f,s,16);put(f,s,d,f.add(row(f,s,0),f.c(16)),ps);put(f,s,d,f.add(row(f,s,0),f.c(24)),cs)
 node=field(f,n,p,i,1,'content');tag=kind(f,n,node);bt=T+['u64']*2
 f.br(anyof(f,eq(f,tag,f.c(NONE)),eq(f,tag,f.c(0))),'calls',a[:-1]+[ps,cs],'content',a[:-1]+[ps,cs,node,tag])
 a=f.block('content',bt+['u64']*2);n,p,s,d,q,i,ps,cs,node,tag=a
 f.br(eq(f,tag,f.c(5)),'text',a[:-1],'parts',a)
 a=f.block('text',bt+['u64']);n,p,s,d,q,i,ps,cs,node=a;put(f,s,d,f.add(row(f,s,0),f.c(4)),f.c(1));f.call('_cval_string',[n,s,d,node,f.add(row(f,s,0),f.c(8)),f.c(0)]);f.j('calls',*a[:-1])
 a=f.block('parts',bt+['u64']*2);n,p,s,d,q,i,ps,cs,node,tag=a
 a=gate(f,eq(f,tag,f.c(6)),a[:-1],bt+['u64'],'parts_start');n,p,s,d,q,i,ps,cs,node=a;put(f,s,d,f.add(row(f,s,0),f.c(4)),f.c(2))
 f.j('part_loop',*a[:-1],f.add(node,f.c(1)),rd(f,n,node,8));lt=bt+['u64']*2
 a=f.block('part_loop',lt);f.br(f.cmp('lt',a[-2],a[-1]),'part',a,'calls',a[:-2])
 a=f.block('part',lt);n,p,s,d,q,i,ps,cs,current,stop=a;status=f.call('_cval_part',a[:5]+[current]);f.br(eq(f,status,f.c(0)),'part_loop',a[:-2]+[rd(f,n,current,8),stop],'bad',[])
 a=f.block('calls',bt);n,p,s,d,q,i,ps,cs=a;put(f,s,d,f.add(row(f,s,0),f.c(20)),f.sub(state(f,s,8),ps));node=field(f,n,p,i,2,'tool_calls');tag=kind(f,n,node)
 f.br(eq(f,tag,f.c(NONE)),'optional',a,'calls_array',a+[node,tag])
 a=f.block('calls_array',bt+['u64']*2);n,p,s,d,q,i,ps,cs,node,tag=a
 a=gate(f,eq(f,tag,f.c(6)),a[:-1],bt+['u64'],'calls_start');n,p,s,d,q,i,ps,cs,node=a
 f.j('call_loop',*a[:-1],f.add(node,f.c(1)),rd(f,n,node,8))
 a=f.block('call_loop',lt);f.br(f.cmp('lt',a[-2],a[-1]),'call',a,'optional',a[:-2])
 a=f.block('call',lt);n,p,s,d,q,i,ps,cs,current,stop=a;status=f.call('_cval_call',a[:5]+[current]);f.br(eq(f,status,f.c(0)),'call_loop',a[:-2]+[rd(f,n,current,8),stop],'bad',[])
 a=f.block('optional',bt);n,p,s,d,q,i,ps,cs=a;put(f,s,d,f.add(row(f,s,0),f.c(28)),f.sub(state(f,s,16),cs))
 for ordinal,name,at in [(3,'tool_call_id',32),(4,'name',44)]:
  n,p,s,d,q,i,ps,cs=a;result=f.call('_cval_string',[n,s,d,field(f,n,p,i,ordinal,name),f.add(row(f,s,0),f.c(at+4)),f.c(1)])
  a=gate(f,f.cmp('lt',result,f.c(2)),a+[result],bt+['u64'],'optional'+str(ordinal));n,p,s,d,q,i,ps,cs,present=a
  put(f,s,d,f.add(row(f,s,0),f.c(at)),present);a=a[:-1]
 n,p,s,d,q,i,ps,cs=a;setstate(f,s,0,f.add(state(f,s,0),f.c(1)));f.ret(f.c(0));error(f);out.append(f.end())

def emit_walk(out):
 f=F('_cval_walk',T);n,p,s,d,q,i=f.p;status=f.call('_cval_struct',[n,i,f.c(0),f.c(3)])
 a=gate(f,eq(f,status,f.c(0)),f.p,T,'messages');n,p,s,d,q,i=a;node=field(f,n,p,i,0,'messages');tag=kind(f,n,node)
 f.br(eq(f,tag,f.c(NONE)),'tools',a,'messages_array',a+[node,tag])
 a=f.block('messages_array',T+['u64']*2);n,p,s,d,q,i,node,tag=a
 a=gate(f,eq(f,tag,f.c(6)),a[:-1],T+['u64'],'messages_start');n,p,s,d,q,i,node=a
 f.j('message_loop',*a[:-1],f.add(node,f.c(1)),rd(f,n,node,8));lt=T+['u64']*2
 a=f.block('message_loop',lt);f.br(f.cmp('lt',a[-2],a[-1]),'message',a,'tools',a[:-2])
 a=f.block('message',lt);n,p,s,d,q,i,current,stop=a;status=f.call('_cval_message',a[:5]+[current]);f.br(eq(f,status,f.c(0)),'message_loop',a[:-2]+[rd(f,n,current,8),stop],'bad',[])
 a=f.block('tools',T);n,p,s,d,q,i=a;node=field(f,n,p,i,1,'tools');tag=kind(f,n,node)
 f.br(anyof(f,eq(f,tag,f.c(NONE)),eq(f,tag,f.c(0))),'choice',a,'tools_array',a+[node,tag])
 a=f.block('tools_array',T+['u64']*2);n,p,s,d,q,i,node,tag=a
 a=gate(f,eq(f,tag,f.c(6)),a[:-1],T+['u64'],'tools_start');n,p,s,d,q,i,node=a;put(f,s,d,f.c(20),f.c(1))
 f.j('tool_loop',*a[:-1],f.add(node,f.c(1)),rd(f,n,node,8))
 a=f.block('tool_loop',lt);f.br(f.cmp('lt',a[-2],a[-1]),'tool',a,'choice',a[:-2])
 a=f.block('tool',lt);n,p,s,d,q,i,current,stop=a;status=f.call('_cval_tool',a[:5]+[current]);f.br(eq(f,status,f.c(0)),'tool_loop',a[:-2]+[rd(f,n,current,8),stop],'bad',[])
 a=f.block('choice',T);n,p,s,d,q,i=a;status=f.call('_cval_choice',a[:5]+[field(f,n,p,i,2,'tool_choice')])
 a=gate(f,eq(f,status,f.c(0)),a,T,'header');n,p,s,d,q,i=a;put(f,s,d,f.c(0),f.c(0x31585443))
 for j in range(4):put(f,s,d,f.c(4+j*4),state(f,s,j*8))
 f.ret(f.c(0));error(f);out.append(f.end())

def emit_public(out):
 types=['readbuf','readbuf','u32','mutbuf','mutbuf','mutbuf','u32']
 f=F('_cval_drive',types,'u32',alloc=True);n,p,root,d,q,m,writing=f.p
 valid=f.call('pc_value_forest_validate',[n,p],'u32')
 f.br(eq(f,valid,f.c(0,'u32')),'index',f.p,'return',[f.c(FOREST,'u32')])
 a=f.block('index',types);n,p,root,d,q,m,writing=a
 f.br(f.cmp('lt',f.cast(root,'u64'),f.div(length(f,n),f.c(48))),'allocate',a,'return',[f.c(INDEX,'u32')])
 a=f.block('allocate',types);owner,ok=alloc(f,f.c(96,'usize'))
 f.br(ok,'measure',a+[owner],'cleanup',[owner,f.c(ALLOC,'u32')]);ot=types+['buffer']
 a=f.block('measure',ot);n,p,root,d,q,m,writing,owner=a;s=loan(f,owner,True);setstate(f,s,32,length(f,p))
 status=f.call('_cval_walk',[n,p,s,d,q,f.cast(root,'u64')]);end(f,s)
 f.br(eq(f,status,f.c(0)),'profile',a,'cleanup',[owner,f.cast(status,'u32')])
 a=f.block('profile',ot);n,p,root,d,q,m,writing,owner=a;s=loan(f,owner,True);dbytes=f.c(64)
 for j,width in enumerate([64,48,32,32]):dbytes=f.add(dbytes,f.mul(state(f,s,j*8),f.c(width)))
 pbytes=state(f,s,32);end(f,s)
 f.br(both(f,f.cmp('le',dbytes,f.c(MAX)),f.cmp('le',pbytes,f.c(MAX))),'capacity',a+[dbytes,pbytes],'cleanup',[owner,f.c(LIMIT,'u32')]);ct=ot+['u64']*2
 a=f.block('capacity',ct);n,p,root,d,q,m,writing,owner,dbytes,pbytes=a
 enough=both(f,f.cmp('ge',length(f,d),dbytes),f.cmp('ge',length(f,q),pbytes))
 good=both(f,f.cmp('ge',length(f,m),f.c(32)),anyof(f,eq(f,writing,f.c(0,'u32')),enough))
 f.br(good,'mode',a,'cleanup',[owner,f.c(SMALL,'u32')])
 a=f.block('mode',ct);f.br(eq(f,a[6],f.c(1,'u32')),'emit',a,'publish',a)
 a=f.block('emit',ct);n,p,root,d,q,m,writing,owner,dbytes,pbytes=a;s=loan(f,owner,True)
 for j in range(4):setstate(f,s,48+j*8,state(f,s,j*8));setstate(f,s,j*8,f.c(0))
 setstate(f,s,32,length(f,p));setstate(f,s,40,f.c(1))
 f.op('buffer.fill_range',[d,f.c(0,'usize'),f.cast(dbytes,'usize'),f.c(0,'u8')])
 f.op('buffer.copy_range',[q,p,f.c(0,'usize'),f.c(0,'usize'),f.op('buffer.len',[p],'usize')])
 # Measurement admitted every field; the second walk has immutable input.
 f.call('_cval_walk',[n,p,s,d,q,f.cast(root,'u64')]);end(f,s);f.j('publish',*a)
 a=f.block('publish',ct);n,p,root,d,q,m,writing,owner,dbytes,pbytes=a;s=loan(f,owner,True)
 values=[dbytes,pbytes,*[state(f,s,j*8) for j in range(4)],f.cast(root,'u64'),f.c(0)]
 for j,value in enumerate(values):f.call('_cval_store',[m,f.c(j*4),value,f.c(4)])
 end(f,s);f.j('cleanup',owner,f.c(0,'u32'))
 owner,status=f.block('cleanup',['buffer','u32']);cleanup(f,[owner],status)
 status,=f.block('return',['u32']);f.ret(status);out.append(f.end())

 f=F('pc_context_value_extract',types[:-1],'u32',alloc=True);f.ret(f.call('_cval_drive',f.p+[f.c(1,'u32')],'u32'));out.append(f.end())
 f=F('pc_context_value_size',['readbuf','readbuf','u32','mutbuf'],'u32',alloc=True);n,p,root,m=f.p;owners=[]
 for _ in range(2):owner,ok=alloc(f,f.c(0,'usize'));owners.append(owner)
 d,q=[loan(f,owner,True) for owner in owners];status=f.call('_cval_drive',[n,p,root,d,q,m,f.c(0,'u32')],'u32');end(f,d,q);cleanup(f,owners,status);out.append(f.end())

 f=F('pc_context_value_validate',['readbuf','readbuf','u32'],'u32',alloc=True);meta,ok=alloc(f,f.c(32,'usize'))
 f.br(ok,'size',f.p+[meta],'meta_cleanup',[meta,f.c(ALLOC,'u32')]);st=['readbuf','readbuf','u32','buffer']
 a=f.block('size',st);n,p,root,meta=a;m=loan(f,meta,True);status=f.call('pc_context_value_size',[n,p,root,m],'u32');end(f,m)
 f.br(eq(f,status,f.c(0,'u32')),'allocate',a,'meta_cleanup',[meta,status])
 a=f.block('allocate',st);n,p,root,meta=a;m=loan(f,meta)
 dbytes=f.call('_vf_load',[m,f.c(0,'usize'),f.c(4,'usize')]);pbytes=f.call('_vf_load',[m,f.c(4,'usize'),f.c(4,'usize')]);end(f,m)
 descriptors,dok=alloc(f,f.cast(dbytes,'usize'));strings,pok=alloc(f,f.cast(pbytes,'usize'));owners=[meta,descriptors,strings]
 f.br(both(f,dok,pok),'extract',a+[descriptors,strings],'all_cleanup',owners+[f.c(ALLOC,'u32')]);vt=st+['buffer']*2
 a=f.block('extract',vt);n,p,root,meta,descriptors,strings=a;d,q,m=[loan(f,x,True) for x in [descriptors,strings,meta]]
 status=f.call('pc_context_value_extract',[n,p,root,d,q,m],'u32');end(f,d,q,m)
 f.br(eq(f,status,f.c(0,'u32')),'validate',a,'all_cleanup',a[-3:]+[status])
 a=f.block('validate',vt);n,p,root,meta,descriptors,strings=a;d,q=[loan(f,x) for x in [descriptors,strings]]
 status=f.call('pc_context_validate',[d,q,n,p],'u32');end(f,d,q);f.j('all_cleanup',*a[-3:],status)
 a=f.block('all_cleanup',['buffer']*3+['u32']);cleanup(f,a[:-1],a[-1])
 meta,status=f.block('meta_cleanup',['buffer','u32']);cleanup(f,[meta],status);out.append(f.end())

def main():
 parser=argparse.ArgumentParser();parser.add_argument('--check',action='store_true');args=parser.parse_args()
 abi=dict(schema='pipecat.hia.abi.v1',dependencies=['services/context'],borrowed_exports=[dict(name='pc_context_value_'+name,max_extent=MAX) for name in ['size','extract','validate']])
 for path,text in [(HERE/'context_value.hia',render()),(HERE/'context_value.abi.json',json.dumps(abi,indent=2)+'\n')]:
  if args.check:
   if not path.is_file() or path.read_text()!=text:raise SystemExit('generated source differs: '+str(path))
  else:path.write_text(text)

if __name__=='__main__':main()
