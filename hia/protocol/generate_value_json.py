#!/usr/bin/env python3
"""Emit iterative, atomic JSON Value serialization for Value forest ABI v1."""
from pathlib import Path
import argparse,json
from generate_json_number_format import F,clear
HERE=Path(__file__).resolve().parent
BAD_FOREST,BAD_INDEX,SMALL,ALLOC,LIMIT=range(0x80000a01,0x80000a06)
MAX=1<<20
def field(f,nodes,index,offset,width=4):
 at=f.add(f.mul(index,f.c(48)),f.c(offset))
 return f.call('_vf_load',[nodes,f.cast(at,'usize'),f.c(width,'usize')])
def blen(f,b):return f.cast(f.op('buffer.len',[b],'usize'),'u64')
def byte(f,b,at):return f.cast(f.op('buffer.load',[b,f.cast(at,'usize')],'u8'),'u64')
def put(f,b,at,v):
 f.op('buffer.store',[b,f.cast(at,'usize'),f.cast(v,'u8')])
 return f.add(at,f.c(1))
def literal(f,out,pos,value):
 for b in value.encode():pos=put(f,out,pos,f.c(b))
 return pos
def short(f,value):
 result=f.c(0)
 for b,escape in [(8,98),(9,116),(10,110),(12,102),(13,114),(34,34),(92,92)]:
  result=f.sel(f.cmp('eq',value,f.c(b)),f.c(escape),result)
 return result
def render():
 parts=['hia-asm.v1 hepta.hia.program.v8 pipecat_value_json\n']
 f=F('_vj_qsize',['readbuf','u64','u64']);pool,at,length=f.p
 f.j('loop',pool,at,f.add(at,length),f.c(2))
 pool,at,end,size=f.block('loop',['readbuf','u64','u64','u64'])
 f.br(f.cmp('lt',at,end),'byte',[pool,at,end,size],'done',[size])
 pool,at,end,size=f.block('byte',['readbuf','u64','u64','u64']);v=byte(f,pool,at);esc=short(f,v)
 width=f.sel(f.cmp('ne',esc,f.c(0)),f.c(2),f.sel(f.cmp('lt',v,f.c(32)),f.c(6),f.c(1)))
 f.j('loop',pool,f.add(at,f.c(1)),end,f.add(size,width))
 size,=f.block('done',['u64']);f.ret(size);parts.append(f.end())
 f=F('_vj_quote',['readbuf','u64','u64','mutbuf','u64']);pool,at,length,out,pos=f.p
 pos=put(f,out,pos,f.c(34));f.j('loop',pool,at,f.add(at,length),out,pos)
 pool,at,end,out,pos=f.block('loop',['readbuf','u64','u64','mutbuf','u64'])
 f.br(f.cmp('lt',at,end),'byte',[pool,at,end,out,pos],'done',[out,pos])
 pool,at,end,out,pos=f.block('byte',['readbuf','u64','u64','mutbuf','u64']);v=byte(f,pool,at);esc=short(f,v)
 f.br(f.cmp('ne',esc,f.c(0)),'short',[pool,at,end,out,pos,esc],'other',[pool,at,end,out,pos,v])
 pool,at,end,out,pos,esc=f.block('short',['readbuf','u64','u64','mutbuf','u64','u64'])
 pos=put(f,out,pos,f.c(92));pos=put(f,out,pos,esc);f.j('loop',pool,f.add(at,f.c(1)),end,out,pos)
 pool,at,end,out,pos,v=f.block('other',['readbuf','u64','u64','mutbuf','u64','u64'])
 f.br(f.cmp('lt',v,f.c(32)),'control',[pool,at,end,out,pos,v],'plain',[pool,at,end,out,pos,v])
 pool,at,end,out,pos,v=f.block('control',['readbuf','u64','u64','mutbuf','u64','u64'])
 pos=literal(f,out,pos,'\\u00')
 for nibble in [f.shr(v,f.c(4)),f.band(v,f.c(15))]:
  digit=f.sel(f.cmp('lt',nibble,f.c(10)),f.add(nibble,f.c(48)),f.add(nibble,f.c(87)));pos=put(f,out,pos,digit)
 f.j('loop',pool,f.add(at,f.c(1)),end,out,pos)
 pool,at,end,out,pos,v=f.block('plain',['readbuf','u64','u64','mutbuf','u64','u64'])
 pos=put(f,out,pos,v);f.j('loop',pool,f.add(at,f.c(1)),end,out,pos)
 out,pos=f.block('done',['mutbuf','u64']);f.ret(put(f,out,pos,f.c(34)));parts.append(f.end())
 f=F('_vj_number',['u64','u64','mutbuf']);tag,bits,work=f.p
 f.br(f.cmp('eq',tag,f.c(4)),'float',[bits,work],'integer',[tag,bits,work])
 bits,work=f.block('float',['u64','mutbuf']);f.ret(f.call('_jnf_float',[bits,work]))
 tag,bits,work=f.block('integer',['u64','u64','mutbuf']);f.ret(f.call('_jnf_integer',[bits,f.cast(f.sub(tag,f.c(1)),'u32'),work]));parts.append(f.end())
 f=F('_vj_digits',['mutbuf','mutbuf','u64','u64']);work,out,pos,length=f.p
 f.j('loop',work,out,pos,length,f.c(0))
 work,out,pos,length,i=f.block('loop',['mutbuf','mutbuf','u64','u64','u64'])
 f.br(f.cmp('lt',i,length),'byte',[work,out,pos,length,i],'done',[pos])
 work,out,pos,length,i=f.block('byte',['mutbuf','mutbuf','u64','u64','u64']);v=byte(f,work,f.add(f.c(40),i));pos=put(f,out,pos,v)
 f.j('loop',work,out,pos,length,f.add(i,f.c(1)))
 pos,=f.block('done',['u64']);f.ret(pos);parts.append(f.end())
 for writing in [False,True]:
  types=['readbuf','readbuf','u64']+(['mutbuf'] if writing else [])+['mutbuf']
  f=F('_vj_emit' if writing else '_vj_size',types);base=f.p
  # All loop blocks explicitly carry immutable inputs and mutable output/workspace.
  bt=types+['u64','u64']
  def unpack(values):
   base=values[:-2];i,pos=values[-2:];nodes,pool,root=base[:3];out=base[3] if writing else None;work=base[-1]
   return base,nodes,pool,root,out,work,i,pos
  def char(out,pos,c):return put(f,out,pos,f.c(c)) if writing else f.add(pos,f.c(1))
  def text(out,pos,s):return literal(f,out,pos,s) if writing else f.add(pos,f.c(len(s)))
  def quote(pool,at,length,out,pos):
   return f.call('_vj_quote',[pool,at,length,out,pos]) if writing else f.add(pos,f.call('_vj_qsize',[pool,at,length]))
  f.j('loop',*base,base[2],f.c(0))
  vals=f.block('loop',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  if writing:f.j('prefix',*vals)
  else:f.br(f.cmp('le',pos,f.c(MAX)),'prefix',vals,'limit',[])
  vals=f.block('prefix',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  f.br(f.cmp('eq',i,root),'value',vals,'member',vals)
  vals=f.block('member',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);parent=field(f,nodes,i,4)
  f.br(f.cmp('eq',i,f.add(parent,f.c(1))),'key',vals,'comma',vals)
  vals=f.block('comma',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);pos=char(out,pos,44);f.j('key',*base,i,pos)
  vals=f.block('key',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);parent=field(f,nodes,i,4)
  f.br(f.cmp('eq',field(f,nodes,parent,0),f.c(7)),'key_string',vals,'value',vals)
  vals=f.block('key_string',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  pos=quote(pool,field(f,nodes,i,24),field(f,nodes,i,28),out,pos);pos=char(out,pos,58);f.j('value',*base,i,pos)
  vals=f.block('value',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);tag=field(f,nodes,i,0)
  f.br(f.cmp('eq',tag,f.c(0)),'null',vals,'not_null',vals)
  vals=f.block('null',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);pos=text(out,pos,'null');f.j('advance',*base,i,pos)
  vals=f.block('not_null',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);tag=field(f,nodes,i,0)
  f.br(f.cmp('eq',tag,f.c(1)),'boolean',vals,'not_boolean',vals)
  vals=f.block('boolean',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  f.br(f.cmp('eq',field(f,nodes,i,32,8),f.c(1)),'true',vals,'false',vals)
  for label in ['true','false']:
   vals=f.block(label,bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);pos=text(out,pos,label);f.j('advance',*base,i,pos)
  vals=f.block('not_boolean',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);tag=field(f,nodes,i,0)
  f.br(f.cmp('le',tag,f.c(4)),'number',vals,'not_number',vals)
  vals=f.block('number',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  length=f.call('_vj_number',[field(f,nodes,i,0),field(f,nodes,i,32,8),work])
  pos=f.call('_vj_digits',[work,out,pos,length]) if writing else f.add(pos,length)
  f.j('advance',*base,i,pos)
  vals=f.block('not_number',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);tag=field(f,nodes,i,0)
  f.br(f.cmp('eq',tag,f.c(5)),'string',vals,'container',vals)
  vals=f.block('string',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  pos=quote(pool,field(f,nodes,i,16),field(f,nodes,i,20),out,pos);f.j('advance',*base,i,pos)
  vals=f.block('container',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);tag=field(f,nodes,i,0)
  if writing:pos=put(f,out,pos,f.sel(f.cmp('eq',tag,f.c(6)),f.c(91),f.c(123)))
  else:pos=f.add(pos,f.c(1))
  f.br(f.cmp('gt',field(f,nodes,i,12),f.c(0)),'loop',base+[f.add(i,f.c(1)),pos],'close',base+[i,pos])
  vals=f.block('close',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);tag=field(f,nodes,i,0)
  if writing:pos=put(f,out,pos,f.sel(f.cmp('eq',tag,f.c(6)),f.c(93),f.c(125)))
  else:pos=f.add(pos,f.c(1))
  f.j('advance',*base,i,pos)
  vals=f.block('advance',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  if writing:f.j('next',*vals)
  else:f.br(f.cmp('le',pos,f.c(MAX)),'next',vals,'limit',[])
  vals=f.block('next',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals)
  f.br(f.cmp('eq',i,root),'done',[pos],'parent',vals)
  vals=f.block('parent',bt);base,nodes,pool,root,out,work,i,pos=unpack(vals);parent=field(f,nodes,i,4);end=field(f,nodes,i,8);parent_end=field(f,nodes,parent,8)
  f.br(f.cmp('lt',end,parent_end),'loop',base+[end,pos],'close',base+[parent,pos])
  pos,=f.block('done',['u64']);f.ret(pos)
  if not writing:f.block('limit');f.ret(f.c(LIMIT))
  parts.append(f.end())
 for writing in [False,True]:
  types=['readbuf','readbuf','u32']+(['mutbuf'] if writing else [])
  f=F('pc_value_json_write' if writing else 'pc_value_json_size',types,'u32',alloc=True);args=f.p
  status=f.call('pc_value_forest_validate',args[:2],'u32')
  f.br(f.cmp('eq',status,f.c(0,'u32')),'index',args,'error',[f.c(BAD_FOREST,'u32')])
  args=f.block('index',types);n=f.div(blen(f,args[0]),f.c(48))
  f.br(f.cmp('lt',f.cast(args[2],'u64'),n),'allocate',args,'error',[f.c(BAD_INDEX,'u32')])
  args=f.block('allocate',types);owner,ok=f.var(),f.var();f.lines.append('  '+owner+':buffer,'+ok+':bool = buffer.try_new('+f.c(64,'usize')+')')
  f.br(ok,'measure',args+[owner],'allocation',[owner])
  vals=f.block('measure',types+['buffer']);args,owner=vals[:-1],vals[-1];work=f.op('borrow.mut',[owner],'mutbuf')
  length=f.call('_vj_size',[args[0],args[1],f.cast(args[2],'u64'),work]);f.op('loan.end',[work])
  f.br(f.cmp('le',length,f.c(MAX)),'measured',args+[owner,length],'failed',[owner,f.cast(length,'u32')])
  vals=f.block('measured',types+['buffer','u64']);args,owner,length=vals[:-2],vals[-2],vals[-1]
  if writing:
   f.br(f.cmp('ge',blen(f,args[-1]),length),'emit',args+[owner,length],'failed',[owner,f.c(SMALL,'u32')])
   vals=f.block('emit',types+['buffer','u64']);args,owner,length=vals[:-2],vals[-2],vals[-1]
   work=f.op('borrow.mut',[owner],'mutbuf');result=f.call('_vj_emit',[args[0],args[1],f.cast(args[2],'u64'),args[-1],work]);f.op('loan.end',[work]);clear(f,owner);f.ret(f.cast(result,'u32'))
  else:clear(f,owner);f.ret(f.cast(length,'u32'))
  owner,result=f.block('failed',['buffer','u32']);clear(f,owner);f.ret(result)
  owner,=f.block('allocation',['buffer']);clear(f,owner);f.ret(f.c(ALLOC,'u32'))
  result,=f.block('error',['u32']);f.ret(result);parts.append(f.end())
 return '\n'.join(parts)
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--check',action='store_true');a=p.parse_args()
 abi={'schema':'pipecat.hia.abi.v1','dependencies':['protocol/value_forest','protocol/json_number_format'],'borrowed_exports':[{'name':n,'max_extent':MAX} for n in ['pc_value_json_size','pc_value_json_write']]}
 for p,s in [(HERE/'value_json.hia',render()),(HERE/'value_json.abi.json',json.dumps(abi,indent=2)+'\n')]:
  if a.check:
   if p.read_text()!=s:raise SystemExit('generated source differs: '+str(p))
  else:p.write_text(s)
if __name__=='__main__':main()
