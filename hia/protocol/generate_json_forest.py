#!/usr/bin/env python3
"""Generate native JSON materialization, decoded-key sorting and atomic publication."""
from pathlib import Path
import argparse,json
from generate_json_number_format import F,clear
HERE=Path(__file__).resolve().parent
MAX=1<<20
TOKENS=MAX//32
ROWS=MAX//48
NONE=(1<<64)-1
SMALL,ALLOC,LIMIT=0x80000b01,0x80000b02,0x80000b03
def le(f,b,at,width=8,mutable=False):return f.call('_jf_load_m' if mutable else '_jf_load_r',[b,at,f.c(width)])
def store(f,b,at,value,width=8):return f.call('_jf_store',[b,at,value,f.c(width)])
def tab(f,b,i,offset,mutable=False):return le(f,b,f.add(f.mul(i,f.c(64)),f.c(offset)),mutable=mutable)
def set_tab(f,b,i,offset,value):return store(f,b,f.add(f.mul(i,f.c(64)),f.c(offset)),value)
def desc(f,b,i,offset):return le(f,b,f.add(f.mul(i,f.c(32)),f.c(offset)))
def idx(f,b,i,mutable=True):return le(f,b,f.mul(i,f.c(8)),mutable=mutable)
def set_idx(f,b,i,value):return store(f,b,f.mul(i,f.c(8)),value)
def length(f,b):return f.cast(f.op('buffer.len',[b],'usize'),'u64')
def read(f,owner):return f.op('borrow.read',[owner],'readbuf')
def write(f,owner):return f.op('borrow.mut',[owner],'mutbuf')
def end_loans(f,*loans):
 for loan in loans:f.op('loan.end',[loan])
def cleanup(f,owners,result):
 for owner in owners:clear(f,owner)
 f.ret(result)
def render():
 parts=['hia-asm.v1 hepta.hia.program.v8 pipecat_json_forest\n']
 for mutable in [False,True]:
  typ='mutbuf' if mutable else 'readbuf';f=F('_jf_load_m' if mutable else '_jf_load_r',[typ,'u64','u64'])
  b,at,width=f.p;f.j('loop',b,at,width,f.c(0),f.c(0))
  b,at,width,i,value=f.block('loop',[typ]+['u64']*4)
  f.br(f.cmp('lt',i,width),'byte',[b,at,width,i,value],'done',[value])
  b,at,width,i,value=f.block('byte',[typ]+['u64']*4)
  x=f.cast(f.op('buffer.load',[b,f.cast(f.add(at,i),'usize')],'u8'),'u64')
  value=f.bor(value,f.shl(x,f.mul(i,f.c(8))));f.j('loop',b,at,width,f.add(i,f.c(1)),value)
  value,=f.block('done',['u64']);f.ret(value);parts.append(f.end())
 f=F('_jf_store',['mutbuf','u64','u64','u64']);b,at,value,width=f.p;f.j('loop',b,at,value,width,f.c(0))
 b,at,value,width,i=f.block('loop',['mutbuf']+['u64']*4)
 f.br(f.cmp('lt',i,width),'byte',[b,at,value,width,i],'done',[])
 b,at,value,width,i=f.block('byte',['mutbuf']+['u64']*4)
 f.op('buffer.store',[b,f.cast(f.add(at,i),'usize'),f.cast(f.shr(value,f.mul(i,f.c(8))),'u8')])
 f.j('loop',b,at,value,width,f.add(i,f.c(1)));f.block('done');f.ret(f.c(0));parts.append(f.end())

 # All tokens were admitted first. Unquoting into a source_len private pool
 # cannot expand and each raw source string is decoded once.
 t=['readbuf','u64','u64','mutbuf','u64'];f=F('_jf_unquote_at',t)
 src,start,stop,pool,pos=f.p;f.j('loop',src,f.add(start,f.c(1)),stop,pool,pos)
 src,at,stop,pool,pos=f.block('loop',t)
 f.br(f.cmp('lt',at,f.sub(stop,f.c(1))),'byte',[src,at,stop,pool,pos],'done',[pos])
 src,at,stop,pool,pos=f.block('byte',t);value=f.call('_pc_json_byte',[src,at])
 f.br(f.cmp('eq',value,f.c(92)),'escaped',[src,at,stop,pool,pos],'plain',[src,at,stop,pool,pos,value])
 src,at,stop,pool,pos=f.block('escaped',t);packed=f.call('_pc_js_escaped_scalar',[src,at,stop])
 pos=f.call('_pc_js_write_utf8',[pool,pos,f.band(packed,f.c(0xffffffff))]);f.j('loop',src,f.shr(packed,f.c(32)),stop,pool,pos)
 src,at,stop,pool,pos,value=f.block('plain',t+['u64']);f.op('buffer.store',[pool,f.cast(pos,'usize'),f.cast(value,'u8')])
 f.j('loop',src,f.add(at,f.c(1)),stop,pool,f.add(pos,f.c(1)))
 pos,=f.block('done',['u64']);f.ret(pos);parts.append(f.end())

 # Private 64-byte token: tag, bits/container count, string offset/length,
 # first child, next sibling, key token, tail/later output row index.
 t=['readbuf','readbuf','mutbuf','mutbuf','mutbuf','mutbuf','u64']
 f=F('_jf_materialize',t);f.j('loop',*f.p,f.c(0),f.c(0),f.c(0));lt=t+['u64']*3
 a=f.block('loop',lt);src,ds,table,pool,number,order,count,i,pos,keys=a
 f.br(f.cmp('lt',i,count),'token',a,'done',[keys])
 a=f.block('token',lt);src,ds,table,pool,number,order,count,i,pos,keys=a;kind=desc(f,ds,i,0);tag=f.c(0)
 for k,v in [(1,7),(2,6),(3,5),(5,1),(6,1),(8,8)]:tag=f.sel(f.cmp('eq',kind,f.c(k)),f.c(v),tag)
 set_tab(f,table,i,0,tag);set_tab(f,table,i,8,f.sel(f.cmp('eq',kind,f.c(5)),f.c(1),f.c(0)))
 for off in [32,40,48,56]:set_tab(f,table,i,off,f.c(NONE))
 f.br(f.either(f.cmp('eq',kind,f.c(3)),f.cmp('eq',kind,f.c(8))),'string',a,'not_string',a)
 a=f.block('string',lt);src,ds,table,pool,number,order,count,i,pos,keys=a;start=desc(f,ds,i,8);stop=f.add(start,desc(f,ds,i,16))
 finish=f.call('_jf_unquote_at',[src,start,stop,pool,pos]);set_tab(f,table,i,16,pos);set_tab(f,table,i,24,f.sub(finish,pos))
 f.br(f.cmp('eq',desc(f,ds,i,0),f.c(8)),'key',a[:-2]+[finish,keys],'link',a[:-2]+[finish,keys])
 a=f.block('key',lt);src,ds,table,pool,number,order,count,i,pos,keys=a;set_idx(f,order,keys,i)
 f.j('loop',*a[:7],f.add(i,f.c(1)),pos,f.add(keys,f.c(1)))
 a=f.block('not_string',lt);src,ds,table,pool,number,order,count,i,pos,keys=a
 f.br(f.cmp('eq',desc(f,ds,i,0),f.c(4)),'number',a,'link',a)
 a=f.block('number',lt);src,ds,table,pool,number,order,count,i,pos,keys=a;start=desc(f,ds,i,8);stop=f.add(start,desc(f,ds,i,16))
 result=f.call('pc_json_number_parse_range',[src,f.cast(start,'usize'),f.cast(stop,'usize'),number],'u32')
 f.br(f.cmp('eq',result,f.c(0,'u32')),'number_ok',a,'failure',[f.cast(result,'u64')])
 a=f.block('number_ok',lt);src,ds,table,pool,number,order,count,i,pos,keys=a
 set_tab(f,table,i,0,f.add(le(f,number,f.c(0),mutable=True),f.c(1)));set_tab(f,table,i,8,le(f,number,f.c(8),mutable=True));f.j('link',*a)
 a=f.block('link',lt);src,ds,table,pool,number,order,count,i,pos,keys=a;parent=desc(f,ds,i,24)
 f.br(f.cmp('eq',parent,f.c(NONE)),'next',a,'child',a+[parent])
 a=f.block('child',lt+['u64']);src,ds,table,pool,number,order,count,i,pos,keys,parent=a
 f.br(f.cmp('eq',desc(f,ds,parent,0),f.c(1)),'member',a,'array',a)
 a=f.block('member',lt+['u64']);src,ds,table,pool,number,order,count,i,pos,keys,parent=a
 set_tab(f,table,i,48,f.sub(i,f.c(1)));f.j('next',*a[:-1])
 a=f.block('array',lt+['u64']);src,ds,table,pool,number,order,count,i,pos,keys,parent=a;tail=tab(f,table,parent,56,True)
 f.br(f.cmp('eq',tail,f.c(NONE)),'first',a,'append',a+[tail])
 a=f.block('first',lt+['u64']);src,ds,table,pool,number,order,count,i,pos,keys,parent=a
 set_tab(f,table,parent,32,i);f.j('tail',*a)
 a=f.block('append',lt+['u64']*2);src,ds,table,pool,number,order,count,i,pos,keys,parent,tail=a
 set_tab(f,table,tail,40,i);f.j('tail',*a[:-1])
 a=f.block('tail',lt+['u64']);src,ds,table,pool,number,order,count,i,pos,keys,parent=a
 set_tab(f,table,parent,56,i);set_tab(f,table,parent,8,f.add(tab(f,table,parent,8,True),f.c(1)));f.j('next',*a[:-1])
 a=f.block('next',lt);f.j('loop',*a[:7],f.add(a[7],f.c(1)),*a[8:])
 keys,=f.block('done',['u64']);f.ret(keys);result,=f.block('failure',['u64']);f.ret(result);parts.append(f.end())

 # Group by object parent, then compare decoded UTF-8 bytes.
 t=['readbuf','readbuf','readbuf','u64','u64'];f=F('_jf_keycmp',t);ds,table,pool,a,b=f.p;pa,pb=desc(f,ds,a,24),desc(f,ds,b,24)
 f.br(f.cmp('eq',pa,pb),'strings',f.p,'parents',[pa,pb]);pa,pb=f.block('parents',['u64']*2)
 f.ret(f.sel(f.cmp('lt',pa,pb),f.c(1),f.c(2)))
 ds,table,pool,a,b=f.block('strings',t);ao,al=tab(f,table,a,16),tab(f,table,a,24);bo,bl=tab(f,table,b,16),tab(f,table,b,24)
 minimum=f.sel(f.cmp('lt',al,bl),al,bl);f.j('loop',pool,ao,al,bo,bl,minimum,f.c(0))
 pool,ao,al,bo,bl,minimum,i=f.block('loop',['readbuf']+['u64']*6)
 f.br(f.cmp('lt',i,minimum),'byte',[pool,ao,al,bo,bl,minimum,i],'length',[al,bl])
 pool,ao,al,bo,bl,minimum,i=f.block('byte',['readbuf']+['u64']*6)
 x=f.op('buffer.load',[pool,f.cast(f.add(ao,i),'usize')],'u8');y=f.op('buffer.load',[pool,f.cast(f.add(bo,i),'usize')],'u8')
 f.br(f.cmp('eq',x,y),'loop',[pool,ao,al,bo,bl,minimum,f.add(i,f.c(1))],'different',[x,y])
 x,y=f.block('different',['u8','u8']);f.ret(f.sel(f.cmp('lt',x,y),f.c(1),f.c(2)))
 al,bl=f.block('length',['u64']*2);f.ret(f.sel(f.cmp('eq',al,bl),f.c(0),f.sel(f.cmp('lt',al,bl),f.c(1),f.c(2))));parts.append(f.end())

 # Stable bottom-up mergesort. Equal keys retain increasing source order.
 t=['readbuf','readbuf','readbuf','mutbuf','u64','u64'];f=F('_jf_sort',t);f.j('pass',*f.p,f.c(1))
 a=f.block('pass',t+['u64']);ds,table,pool,order,count,stride,width=a
 f.br(f.cmp('lt',width,count),'runs',a+[f.c(0)],'done',[])
 a=f.block('runs',t+['u64']*2);ds,table,pool,order,count,stride,width,start=a
 f.br(f.cmp('lt',start,count),'bounds',a,'copy',a[:-1])
 a=f.block('bounds',t+['u64']*2);ds,table,pool,order,count,stride,width,start=a
 mid0,end0=f.add(start,width),f.add(start,f.mul(width,f.c(2)));mid=f.sel(f.cmp('lt',mid0,count),mid0,count);stop=f.sel(f.cmp('lt',end0,count),end0,count)
 f.j('merge',*a,start,mid,mid,stop,start);mt=t+['u64']*7
 a=f.block('merge',mt);ds,table,pool,order,count,stride,width,start,left,mid,right,stop,target=a
 f.br(f.cmp('lt',target,stop),'left_valid',a,'runs',a[:7]+[stop])
 a=f.block('left_valid',mt);f.br(f.cmp('lt',a[8],a[9]),'right_valid',a,'take_right',a)
 a=f.block('right_valid',mt);f.br(f.cmp('lt',a[10],a[11]),'compare',a,'take_left',a)
 a=f.block('compare',mt);ds,table,pool,order,count,stride,width,start,left,mid,right,stop,target=a
 comparison=f.call('_jf_keycmp',[ds,table,pool,idx(f,order,left),idx(f,order,right)])
 f.br(f.cmp('ne',comparison,f.c(2)),'take_left',a,'take_right',a)
 for label,which in [('take_left',8),('take_right',10)]:
  a=f.block(label,mt);ds,table,pool,order,count,stride,width,start,left,mid,right,stop,target=a
  set_idx(f,order,f.add(stride,target),idx(f,order,a[which]));updated=list(a);updated[which]=f.add(a[which],f.c(1));updated[-1]=f.add(target,f.c(1));f.j('merge',*updated)
 a=f.block('copy',t+['u64']);ds,table,pool,order,count,stride,width=a
 f.op('buffer.move_within',[order,f.c(0,'usize'),f.cast(f.mul(stride,f.c(8)),'usize'),f.cast(f.mul(count,f.c(8)),'usize')]);f.j('pass',*a[:-1],f.mul(width,f.c(2)))
 f.block('done');f.ret(f.c(0));parts.append(f.end())

 # Discard every equal key except the last, then link retained object children.
 t=['readbuf','mutbuf','readbuf','readbuf','u64'];f=F('_jf_object_links',t);f.j('loop',*f.p,f.c(0))
 a=f.block('loop',t+['u64']);f.br(f.cmp('lt',a[5],a[4]),'last',a,'done',[])
 a=f.block('last',t+['u64']);f.br(f.cmp('lt',f.add(a[5],f.c(1)),a[4]),'duplicate',a,'link',a)
 a=f.block('duplicate',t+['u64']);ds,table,pool,order,count,i=a;table_read=read(f,table)
 same=f.call('_jf_keycmp',[ds,table_read,pool,idx(f,order,i,False),idx(f,order,f.add(i,f.c(1)),False)]);end_loans(f,table_read)
 f.br(f.cmp('eq',same,f.c(0)),'loop',a[:-1]+[f.add(i,f.c(1))],'link',a)
 a=f.block('link',t+['u64']);ds,table,pool,order,count,i=a;key=idx(f,order,i,False);value=f.add(key,f.c(1));parent=desc(f,ds,key,24);tail=tab(f,table,parent,56,True)
 f.br(f.cmp('eq',tail,f.c(NONE)),'first',a+[value,parent],'append',a+[value,parent,tail])
 a=f.block('first',t+['u64']*3);ds,table,pool,order,count,i,value,parent=a;set_tab(f,table,parent,32,value);f.j('tail',*a)
 a=f.block('append',t+['u64']*4);ds,table,pool,order,count,i,value,parent,tail=a;set_tab(f,table,tail,40,value);f.j('tail',*a[:-1])
 a=f.block('tail',t+['u64']*3);ds,table,pool,order,count,i,value,parent=a
 set_tab(f,table,parent,56,value);set_tab(f,table,parent,8,f.add(tab(f,table,parent,8,True),f.c(1)));f.j('loop',*a[:5],f.add(i,f.c(1)))
 f.block('done');f.ret(f.c(0));parts.append(f.end())

 f=F('_jf_after',['readbuf','readbuf','u64']);f.j('loop',*f.p)
 ds,table,current=f.block('loop',['readbuf','readbuf','u64']);sibling=tab(f,table,current,40)
 f.br(f.cmp('ne',sibling,f.c(NONE)),'done',[sibling],'parent',[ds,table,current])
 ds,table,current=f.block('parent',['readbuf','readbuf','u64']);parent=desc(f,ds,current,24)
 f.br(f.cmp('eq',parent,f.c(NONE)),'done',[parent],'loop',[ds,table,parent])
 current,=f.block('done',['u64']);f.ret(current);parts.append(f.end())

 f=F('_jf_measure',['readbuf','readbuf']);f.j('loop',*f.p,f.c(0),f.c(0),f.c(0));t=['readbuf','readbuf']+['u64']*3
 ds,table,current,count,size=f.block('loop',t)
 f.br(f.cmp('ne',current,f.c(NONE)),'value',[ds,table,current,count,size],'done',[count,size])
 ds,table,current,count,size=f.block('value',t);count=f.add(count,f.c(1));size=f.add(size,f.sel(f.cmp('eq',tab(f,table,current,0),f.c(5)),tab(f,table,current,24),f.c(0)));key=tab(f,table,current,48)
 f.br(f.cmp('eq',key,f.c(NONE)),'next',[ds,table,current,count,size],'key',[ds,table,current,count,size,key])
 ds,table,current,count,size,key=f.block('key',t+['u64']);f.j('next',ds,table,current,count,f.add(size,tab(f,table,key,24)))
 ds,table,current,count,size=f.block('next',t);child=tab(f,table,current,32)
 f.br(f.cmp('ne',child,f.c(NONE)),'loop',[ds,table,child,count,size],'after',[ds,table,current,count,size])
 ds,table,current,count,size=f.block('after',t);f.j('loop',ds,table,f.call('_jf_after',[ds,table,current]),count,size)
 count,size=f.block('done',['u64']*2);f.ret(f.bor(f.shl(count,f.c(32)),size));parts.append(f.end())

 # All fallible work precedes publication. Emit compact preorder strings.
 t=['readbuf','mutbuf','readbuf','mutbuf','mutbuf'];f=F('_jf_emit',t);f.j('visit',*f.p,f.c(0),f.c(0),f.c(0));et=t+['u64']*3
 a=f.block('visit',et);ds,table,pool,nodes,strings,current,count,pos=a;set_tab(f,table,current,56,count);row=f.mul(count,f.c(48))
 f.op('buffer.fill_range',[nodes,f.cast(row,'usize'),f.c(48,'usize'),f.c(0,'u8')]);tag,bits=tab(f,table,current,0,True),tab(f,table,current,8,True)
 store(f,nodes,row,tag,4);store(f,nodes,f.add(row,f.c(8)),f.add(count,f.c(1)),4)
 store(f,nodes,f.add(row,f.c(12)),f.sel(f.cmp('ge',tag,f.c(6)),bits,f.c(0)),4);store(f,nodes,f.add(row,f.c(32)),f.sel(f.cmp('le',tag,f.c(4)),bits,f.c(0)))
 f.br(f.cmp('eq',current,f.c(0)),'root',a,'parent',a)
 a=f.block('root',et);ds,table,pool,nodes,strings,current,count,pos=a;store(f,nodes,f.add(f.mul(count,f.c(48)),f.c(4)),f.c(0xffffffff),4);f.j('key',*a)
 a=f.block('parent',et);ds,table,pool,nodes,strings,current,count,pos=a;parent=desc(f,ds,current,24)
 store(f,nodes,f.add(f.mul(count,f.c(48)),f.c(4)),tab(f,table,parent,56,True),4);f.j('key',*a)
 a=f.block('key',et);ds,table,pool,nodes,strings,current,count,pos=a;key=tab(f,table,current,48,True)
 f.br(f.cmp('eq',key,f.c(NONE)),'string',a,'copy_key',a+[key])
 a=f.block('copy_key',et+['u64']);ds,table,pool,nodes,strings,current,count,pos,key=a;offset,size=tab(f,table,key,16,True),tab(f,table,key,24,True)
 f.op('buffer.copy_range',[strings,pool,f.cast(pos,'usize'),f.cast(offset,'usize'),f.cast(size,'usize')])
 store(f,nodes,f.add(f.mul(count,f.c(48)),f.c(24)),f.sel(f.cmp('eq',size,f.c(0)),f.c(0),pos),4);store(f,nodes,f.add(f.mul(count,f.c(48)),f.c(28)),size,4)
 f.j('string',*a[:7],f.add(pos,size))
 a=f.block('string',et);ds,table,pool,nodes,strings,current,count,pos=a
 f.br(f.cmp('eq',tab(f,table,current,0,True),f.c(5)),'copy_string',a,'advance',a)
 a=f.block('copy_string',et);ds,table,pool,nodes,strings,current,count,pos=a;offset,size=tab(f,table,current,16,True),tab(f,table,current,24,True)
 f.op('buffer.copy_range',[strings,pool,f.cast(pos,'usize'),f.cast(offset,'usize'),f.cast(size,'usize')])
 store(f,nodes,f.add(f.mul(count,f.c(48)),f.c(16)),f.sel(f.cmp('eq',size,f.c(0)),f.c(0),pos),4);store(f,nodes,f.add(f.mul(count,f.c(48)),f.c(20)),size,4)
 f.j('advance',*a[:7],f.add(pos,size))
 a=f.block('advance',et);ds,table,pool,nodes,strings,current,count,pos=a;child=tab(f,table,current,32,True);count=f.add(count,f.c(1))
 f.br(f.cmp('ne',child,f.c(NONE)),'visit',a[:5]+[child,count,pos],'close',a[:6]+[count,pos])
 a=f.block('close',et);ds,table,pool,nodes,strings,current,count,pos=a;row=f.mul(tab(f,table,current,56,True),f.c(48));store(f,nodes,f.add(row,f.c(8)),count,4);sibling=tab(f,table,current,40,True)
 f.br(f.cmp('ne',sibling,f.c(NONE)),'visit',a[:5]+[sibling,count,pos],'climb',a)
 a=f.block('climb',et);ds,table,pool,nodes,strings,current,count,pos=a;parent=desc(f,ds,current,24)
 f.br(f.cmp('eq',parent,f.c(NONE)),'done',[],'close',a[:5]+[parent,count,pos]);f.block('done');f.ret(f.c(0));parts.append(f.end())

 t=['readbuf','mutbuf','mutbuf','mutbuf','u32'];f=F('_jf_drive',t,'u32',alloc=True);src,nodes,strings,metadata,writing=f.p
 status=f.call('pc_json_value_validate',[src],'u32')
 f.br(f.cmp('lt',status,f.c(0x80000000,'u32')),'profile',f.p+[f.cast(status,'u64')],'return',[status])
 a=f.block('profile',t+['u64']);f.br(f.cmp('le',a[-1],f.c(TOKENS)),'metadata',a,'return',[f.c(LIMIT,'u32')])
 a=f.block('metadata',t+['u64']);f.br(f.cmp('ge',length(f,a[3]),f.c(16)),'allocate',a,'return',[f.c(SMALL,'u32')])
 a=f.block('allocate',t+['u64']);src,nodes,strings,metadata,writing,tokens=a
 sizes=[f.mul(tokens,f.c(32)),f.mul(tokens,f.c(64)),length(f,src),f.mul(tokens,f.c(16)),f.c(64)];owners=[];oks=[]
 for size in sizes:
  owner,ok=f.var(),f.var();s=f.cast(size,'usize');f.lines.append('  '+owner+':buffer,'+ok+':bool = buffer.try_new('+s+')');owners.append(owner);oks.append(ok)
 good=oks[0]
 for ok in oks[1:]:good=f.both(good,ok)
 f.br(good,'scan',a+owners,'cleanup',owners+[f.c(ALLOC,'u32')]);ot=t+['u64']+['buffer']*5
 a=f.block('scan',ot);src,nodes,strings,metadata,writing,tokens,descriptors,table_o,pool_o,order_o,number_o=a
 ds=write(f,descriptors);status=f.call('pc_json_scan',[src,ds],'u32');end_loans(f,ds)
 f.br(f.cmp('eq',f.cast(status,'u64'),tokens),'materialize',a,'cleanup',a[-5:]+[f.c(0x80000001,'u32')])
 a=f.block('materialize',ot);src,nodes,strings,metadata,writing,tokens,descriptors,table_o,pool_o,order_o,number_o=a
 ds=read(f,descriptors);table,pool,order,number=[write(f,x) for x in [table_o,pool_o,order_o,number_o]]
 keys=f.call('_jf_materialize',[src,ds,table,pool,number,order,tokens]);end_loans(f,ds,table,pool,order,number)
 f.br(f.cmp('lt',keys,f.c(0x80000000)),'sort',a+[keys],'cleanup',a[-5:]+[f.cast(keys,'u32')])
 a=f.block('sort',ot+['u64']);src,nodes,strings,metadata,writing,tokens,descriptors,table_o,pool_o,order_o,number_o,keys=a
 ds,table,pool=[read(f,x) for x in [descriptors,table_o,pool_o]];order=write(f,order_o)
 f.call('_jf_sort',[ds,table,pool,order,keys,tokens]);end_loans(f,ds,table,pool,order)
 ds,pool,order=[read(f,x) for x in [descriptors,pool_o,order_o]];table=write(f,table_o)
 f.call('_jf_object_links',[ds,table,pool,order,keys]);end_loans(f,ds,table,pool,order)
 ds,table=[read(f,x) for x in [descriptors,table_o]];sizes=f.call('_jf_measure',[ds,table]);end_loans(f,ds,table)
 count,string_bytes=f.shr(sizes,f.c(32)),f.band(sizes,f.c(0xffffffff))
 bounded=f.both(f.cmp('le',count,f.c(ROWS)),f.cmp('le',string_bytes,f.c(MAX)))
 f.br(bounded,'capacity',a[:-1]+[count,string_bytes],'cleanup',a[6:11]+[f.c(LIMIT,'u32')]);ct=ot+['u64']*2
 a=f.block('capacity',ct);src,nodes,strings,metadata,writing,tokens,descriptors,table_o,pool_o,order_o,number_o,count,string_bytes=a
 enough=f.both(f.cmp('ge',length(f,nodes),f.mul(count,f.c(48))),f.cmp('ge',length(f,strings),string_bytes));admitted=f.either(f.cmp('eq',writing,f.c(0,'u32')),enough)
 f.br(admitted,'mode',a,'cleanup',a[6:11]+[f.c(SMALL,'u32')])
 a=f.block('mode',ct);f.br(f.cmp('ne',a[4],f.c(0,'u32')),'emit',a,'publish',a)
 a=f.block('emit',ct);src,nodes,strings,metadata,writing,tokens,descriptors,table_o,pool_o,order_o,number_o,count,string_bytes=a
 ds,pool=[read(f,x) for x in [descriptors,pool_o]];table=write(f,table_o);f.call('_jf_emit',[ds,table,pool,nodes,strings]);end_loans(f,ds,table,pool);f.j('publish',*a)
 a=f.block('publish',ct);src,nodes,strings,metadata,writing,tokens,descriptors,table_o,pool_o,order_o,number_o,number_count,string_bytes=a
 for at,value in [(0,number_count),(4,f.mul(number_count,f.c(48))),(8,string_bytes),(12,tokens)]:store(f,metadata,f.c(at),value,4)
 f.j('cleanup',*a[6:11],f.c(0,'u32'))
 a=f.block('cleanup',['buffer']*5+['u32']);cleanup(f,a[:-1],a[-1]);result,=f.block('return',['u32']);f.ret(result);parts.append(f.end())
 f=F('pc_json_forest_parse',['readbuf','mutbuf','mutbuf','mutbuf'],'u32',alloc=True);f.ret(f.call('_jf_drive',f.p+[f.c(1,'u32')],'u32'));parts.append(f.end())
 f=F('pc_json_forest_size',['readbuf','mutbuf'],'u32',alloc=True);src,metadata=f.p;owners=[]
 for _ in range(2):
  owner,ok=f.var(),f.var();zero=f.c(0,'usize');f.lines.append('  '+owner+':buffer,'+ok+':bool = buffer.try_new('+zero+')');owners.append(owner)
 nodes,strings=[write(f,x) for x in owners];result=f.call('_jf_drive',[src,nodes,strings,metadata,f.c(0,'u32')],'u32');end_loans(f,nodes,strings);cleanup(f,owners,result);parts.append(f.end())
 return '\n'.join(parts)
def main():
 parser=argparse.ArgumentParser(description=__doc__);parser.add_argument('--check',action='store_true');args=parser.parse_args()
 abi={'schema':'pipecat.hia.abi.v1','dependencies':['protocol/json_number','protocol/json_string'],'borrowed_exports':[{'name':name,'max_extent':MAX} for name in ['pc_json_forest_parse','pc_json_forest_size']]}
 for path,data in [(HERE/'json_forest.hia',render()),(HERE/'json_forest.abi.json',json.dumps(abi,indent=2)+'\n')]:
  if args.check:
   if not path.is_file() or path.read_text()!=data:raise SystemExit('generated source differs: '+str(path))
  else:path.write_text(data)
if __name__=='__main__':main()
