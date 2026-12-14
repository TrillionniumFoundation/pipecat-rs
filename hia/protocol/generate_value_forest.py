#!/usr/bin/env python3
"""Expand strict, allocation-free typed serde_json::Value forest admission."""
from pathlib import Path
import argparse,json
class F:
 def __init__(q,name,types,ret):
  q.i=0;q.l=[];q.p=[q.var() for t in types]
  ps=','.join(n+':'+t for n,t in zip(q.p,types))
  q.l=['fn '+name+'('+ps+') -> ('+ret+') effects(read,write,trap) entry(entry)','block entry('+ps+')']
 def var(q):x='v'+str(q.i);q.i+=1;return x
 def block(q,n,ts=()):
  p=[q.var() for t in ts];q.l.append('block '+n+'('+','.join(v+':'+t for v,t in zip(p,ts))+')');return p
 def op(q,n,a=(),t=None,d=None):
  rhs=n+'('+','.join(a)+')'+(' '+json.dumps(d,separators=(',',':')) if d else '')
  if t:
   v=q.var();q.l.append('  '+v+':'+t+' = '+rhs);return v
  q.l.append('  _ = '+rhs)
 def c(q,v,t='u32'):return q.op('const',(),t,{'value':v})
 def call(q,n,a,t=None):return q.op('call',a,t,{'function':n})
 def cast(q,v,t):return q.op('int.cast',[v],t,{'mode':'wrap'})
 def cmp(q,n,a,b):return q.op('compare.'+n,[a,b],'bool')
 def eq(q,a,b):return q.cmp('eq',a,b)
 def ne(q,a,b):return q.cmp('ne',a,b)
 def add(q,a,b,t='u32'):return q.op('int.add.wrap',[a,b],t)
 def sub(q,a,b,t='u32'):return q.op('int.sub.wrap',[a,b],t)
 def mul(q,a,b,t='u32'):return q.op('int.mul.wrap',[a,b],t)
 def fold(q,n,a):
  v=a[0]
  for x in a[1:]:v=q.op(n,[v,x],'bool')
  return v
 def AND(q,*a):return q.fold('bool.and',a)
 def OR(q,*a):return q.fold('bool.or',a)
 def sel(q,c,a,b,t='u32'):return q.op('select',[c,a,b],t)
 def j(q,n,*a):q.l.append('  jump '+n+'('+','.join(a)+')')
 def br(q,c,t,ta,e,ea):q.l.append('  branch '+c+' '+t+'('+','.join(ta)+') '+e+'('+','.join(ea)+')')
 def ret(q,v=None):q.l.append('  ret('+('' if v is None else v)+')')
 def end(q):return '\n'.join(q.l+['end'])+'\n'

MAX=1<<20
ROW=48
NONE=0xffffffff
INVALID=0x80000801
def NF(name,types,ret="u32"):return F(name,types,ret)
def z(f,x):return f.c(x,"usize")
def u(f,x):return f.c(x,"u64")
def n(f,s):return f.op("buffer.len",[s],"usize")
def plus(f,*xs,t="usize"):
 v=xs[0]
 for x in xs[1:]:v=f.add(v,x,t)
 return v
def b(f,s,p):return f.op("buffer.load",[s,p],"u8")
def rd(f,s,p,width=4):return f.call("_vf_load",[s,p,z(f,width)],"u64")
def row(f,s,index,offset,width=4):
 return rd(f,s,plus(f,f.mul(index,z(f,ROW),"usize"),z(f,offset)),width)
def rz(f,s,index,offset):return f.cast(row(f,s,index,offset),"usize")
def r32(f,s,index,offset):return f.cast(row(f,s,index,offset),"u32")
def rem(f,a,v):return f.op("int.rem.checked",[a,z(f,v)],"usize")
def div(f,a,v):return f.op("int.div.checked",[a,z(f,v)],"usize")
def band(f,a,v):return f.op("bit.and",[a,u(f,v)],"u64")
def valid_span(f,pool,offset,length):
 return f.AND(f.cmp("le",offset,n(f,pool)),f.cmp("le",length,f.sub(n(f,pool),offset,"usize")))
def render():
 p=["hia-asm.v1 hepta.hia.program.v8 pipecat_value_forest\n"]
 f=NF("_vf_load",["readbuf","usize","usize"],"u64")
 s,at,width=f.p;f.j("loop",s,at,width,z(f,0),u(f,0))
 s,at,width,i,value=f.block("loop",["readbuf","usize","usize","usize","u64"])
 f.br(f.cmp("lt",i,width),"byte",[s,at,width,i,value],"done",[value])
 s,at,width,i,value=f.block("byte",["readbuf","usize","usize","usize","u64"])
 x=f.cast(b(f,s,plus(f,at,i)),"u64");shift=f.cast(f.mul(i,z(f,8),"usize"),"u64")
 x=f.op("int.shl.checked",[x,shift],"u64")
 value=f.op("bit.or",[value,x],"u64")
 f.j("loop",s,at,width,plus(f,i,z(f,1)),value)
 value,=f.block("done",["u64"]);f.ret(value);p.append(f.end())

 f=NF("_vf_span",["readbuf","usize","usize"])
 s,at,length=f.p
 f.br(valid_span(f,s,at,length),"utf8",[s,at,length],"bad",[])
 s,at,length=f.block("utf8",["readbuf","usize","usize"])
 status=f.call("pc_utf8_validate_range",[s,at,plus(f,at,length)],"u32")
 f.ret(f.sel(f.eq(status,f.c(0)),f.c(0),f.c(INVALID)))
 f.block("bad");f.ret(f.c(INVALID));p.append(f.end())

 f=NF("_vf_compare",["readbuf","usize","usize","usize","usize"])
 s,a,al,bp,bl=f.p;minimum=f.sel(f.cmp("lt",al,bl),al,bl,"usize")
 f.j("loop",s,a,al,bp,bl,minimum,z(f,0))
 s,a,al,bp,bl,minimum,i=f.block("loop",["readbuf","usize","usize","usize","usize","usize","usize"])
 f.br(f.cmp("lt",i,minimum),"bytes",[s,a,al,bp,bl,minimum,i],"lengths",[al,bl])
 s,a,al,bp,bl,minimum,i=f.block("bytes",["readbuf","usize","usize","usize","usize","usize","usize"])
 x=b(f,s,plus(f,a,i));y=b(f,s,plus(f,bp,i))
 f.br(f.eq(x,y),"loop",[s,a,al,bp,bl,minimum,plus(f,i,z(f,1))],"different",[x,y])
 x,y=f.block("different",["u8","u8"]);f.ret(f.sel(f.cmp("lt",x,y),f.c(1),f.c(2)))
 al,bl=f.block("lengths",["usize","usize"])
 f.ret(f.sel(f.eq(al,bl),f.c(0),f.sel(f.cmp("lt",al,bl),f.c(1),f.c(2))));p.append(f.end())

 f=NF("_vf_payload",["readbuf","readbuf","usize"])
 nodes,strings,i=f.p;tag=r32(f,nodes,i,0);end=rz(f,nodes,i,8);count=rz(f,nodes,i,12)
 at=rz(f,nodes,i,16);length=rz(f,nodes,i,20);bits=row(f,nodes,i,32,8)
 ordinary=f.AND(f.eq(at,z(f,0)),f.eq(length,z(f,0)))
 leaf=f.AND(f.eq(count,z(f,0)),f.eq(end,plus(f,i,z(f,1))))
 tag0=f.AND(f.eq(tag,f.c(0)),f.eq(bits,u(f,0)),ordinary,leaf)
 tag1=f.AND(f.eq(tag,f.c(1)),f.cmp("le",bits,u(f,1)),ordinary,leaf)
 tag2=f.AND(f.eq(tag,f.c(2)),ordinary,leaf)
 tag3=f.AND(f.eq(tag,f.c(3)),f.cmp("ge",bits,u(f,1<<63)),ordinary,leaf)
 tag4=f.AND(f.eq(tag,f.c(4)),f.ne(band(f,bits,0x7ff0000000000000),u(f,0x7ff0000000000000)),ordinary,leaf)
 tag67=f.AND(f.cmp("ge",tag,f.c(6)),f.cmp("le",tag,f.c(7)),f.eq(bits,u(f,0)),ordinary)
 f.br(f.eq(tag,f.c(5)),"string",[strings,at,length,bits,leaf],"ordinary",[f.OR(tag0,tag1,tag2,tag3,tag4,tag67)])
 strings,at,length,bits,leaf=f.block("string",["readbuf","usize","usize","u64","bool"])
 good=f.AND(leaf,f.eq(bits,u(f,0)),f.eq(f.call("_vf_span",[strings,at,length],"u32"),f.c(0)))
 f.ret(f.sel(good,f.c(0),f.c(INVALID)))
 good,=f.block("ordinary",["bool"]);f.ret(f.sel(good,f.c(0),f.c(INVALID)));p.append(f.end())

 f=NF("_vf_rows",["readbuf","readbuf"])
 nodes,strings=f.p;count=div(f,n(f,nodes),ROW);f.j("loop",nodes,strings,count,z(f,0))
 nodes,strings,count,i=f.block("loop",["readbuf","readbuf","usize","usize"])
 f.br(f.cmp("lt",i,count),"row",[nodes,strings,count,i],"done",[])
 nodes,strings,count,i=f.block("row",["readbuf","readbuf","usize","usize"])
 tag=r32(f,nodes,i,0);parent=rz(f,nodes,i,4);end=rz(f,nodes,i,8);children=rz(f,nodes,i,12)
 good=f.AND(f.cmp("le",tag,f.c(7)),f.cmp("gt",end,i),f.cmp("le",end,count),
  f.cmp("le",children,f.sub(f.sub(end,i,"usize"),z(f,1),"usize")),
  f.OR(f.eq(parent,z(f,NONE)),f.cmp("lt",parent,i)),f.eq(row(f,nodes,i,40,8),u(f,0)))
 f.br(good,"payload",[nodes,strings,count,i,parent,end],"bad",[])
 nodes,strings,count,i,parent,end=f.block("payload",["readbuf","readbuf","usize","usize","usize","usize"])
 status=f.call("_vf_payload",[nodes,strings,i],"u32")
 f.br(f.eq(status,f.c(0)),"parent",[nodes,strings,count,i,parent,end],"bad",[])
 nodes,strings,count,i,parent,end=f.block("parent",["readbuf","readbuf","usize","usize","usize","usize"])
 key=rz(f,nodes,i,24);kl=rz(f,nodes,i,28)
 f.br(f.eq(parent,z(f,NONE)),"emptykey",[nodes,strings,count,i,key,kl],"child",[nodes,strings,count,i,parent,end,key,kl])
 nodes,strings,count,i,parent,end,key,kl=f.block("child",["readbuf","readbuf","usize","usize","usize","usize","usize","usize"])
 pt=r32(f,nodes,parent,0);pe=rz(f,nodes,parent,8)
 f.br(f.AND(f.cmp("ge",pt,f.c(6)),f.cmp("le",end,pe)),"keykind",[nodes,strings,count,i,pt,key,kl],"bad",[])
 nodes,strings,count,i,pt,key,kl=f.block("keykind",["readbuf","readbuf","usize","usize","u32","usize","usize"])
 f.br(f.eq(pt,f.c(7)),"objectkey",[nodes,strings,count,i,key,kl],"emptykey",[nodes,strings,count,i,key,kl])
 nodes,strings,count,i,key,kl=f.block("objectkey",["readbuf","readbuf","usize","usize","usize","usize"])
 status=f.call("_vf_span",[strings,key,kl],"u32")
 f.br(f.eq(status,f.c(0)),"loop",[nodes,strings,count,plus(f,i,z(f,1))],"bad",[])
 nodes,strings,count,i,key,kl=f.block("emptykey",["readbuf","readbuf","usize","usize","usize","usize"])
 f.br(f.AND(f.eq(key,z(f,0)),f.eq(kl,z(f,0))),"loop",[nodes,strings,count,plus(f,i,z(f,1))],"bad",[])
 f.block("done");f.ret(f.c(0));f.block("bad");f.ret(f.c(INVALID));p.append(f.end())

 f=NF("_vf_container",["readbuf","readbuf","usize","usize","usize","usize","bool"])
 nodes,strings,parent,begin,end,want,ordered=f.p
 f.j("loop",nodes,strings,parent,begin,end,want,ordered,z(f,0),z(f,0),z(f,0))
 nodes,strings,parent,i,end,want,ordered,count,prev,prevlen=f.block("loop",["readbuf","readbuf","usize","usize","usize","usize","bool","usize","usize","usize"])
 f.br(f.cmp("lt",i,end),"child",[nodes,strings,parent,i,end,want,ordered,count,prev,prevlen],"done",[i,end,want,count])
 nodes,strings,parent,i,end,want,ordered,count,prev,prevlen=f.block("child",["readbuf","readbuf","usize","usize","usize","usize","bool","usize","usize","usize"])
 actual=rz(f,nodes,i,4);nexti=rz(f,nodes,i,8);key=rz(f,nodes,i,24);kl=rz(f,nodes,i,28)
 good=f.AND(f.eq(actual,parent),f.cmp("gt",nexti,i),f.cmp("le",nexti,end))
 f.br(good,"ordering",[nodes,strings,parent,nexti,end,want,ordered,count,prev,prevlen,key,kl],"bad",[])
 nodes,strings,parent,nexti,end,want,ordered,count,prev,prevlen,key,kl=f.block("ordering",["readbuf","readbuf","usize","usize","usize","usize","bool","usize","usize","usize","usize","usize"])
 comparison=f.call("_vf_compare",[strings,prev,prevlen,key,kl],"u32")
 good=f.OR(f.op("bool.not",[ordered],"bool"),f.eq(count,z(f,0)),f.eq(comparison,f.c(1)))
 f.br(good,"loop",[nodes,strings,parent,nexti,end,want,ordered,plus(f,count,z(f,1)),key,kl],"bad",[])
 i,end,want,count=f.block("done",["usize","usize","usize","usize"])
 f.ret(f.sel(f.AND(f.eq(i,end),f.OR(f.eq(want,z(f,NONE)),f.eq(want,count))),f.c(0),f.c(INVALID)))
 f.block("bad");f.ret(f.c(INVALID));p.append(f.end())

 f=NF("pc_value_forest_validate",["readbuf","readbuf"])
 nodes,strings=f.p
 f.br(f.AND(f.cmp("le",n(f,nodes),z(f,MAX)),f.cmp("le",n(f,strings),z(f,MAX)),f.eq(rem(f,n(f,nodes),ROW),z(f,0))),
  "rows",[nodes,strings],"bad",[])
 nodes,strings=f.block("rows",["readbuf","readbuf"])
 status=f.call("_vf_rows",[nodes,strings],"u32");count=div(f,n(f,nodes),ROW)
 f.br(f.eq(status,f.c(0)),"forest",[nodes,strings,count],"bad",[])
 nodes,strings,count=f.block("forest",["readbuf","readbuf","usize"])
 status=f.call("_vf_container",[nodes,strings,z(f,NONE),z(f,0),count,z(f,NONE),f.c(False,"bool")],"u32")
 f.br(f.eq(status,f.c(0)),"loop",[nodes,strings,count,z(f,0)],"bad",[])
 nodes,strings,count,i=f.block("loop",["readbuf","readbuf","usize","usize"])
 f.br(f.cmp("lt",i,count),"kind",[nodes,strings,count,i],"done",[])
 nodes,strings,count,i=f.block("kind",["readbuf","readbuf","usize","usize"])
 tag=r32(f,nodes,i,0)
 f.br(f.cmp("ge",tag,f.c(6)),"children",[nodes,strings,count,i,tag],"loop",[nodes,strings,count,plus(f,i,z(f,1))])
 nodes,strings,count,i,tag=f.block("children",["readbuf","readbuf","usize","usize","u32"])
 status=f.call("_vf_container",[nodes,strings,i,plus(f,i,z(f,1)),rz(f,nodes,i,8),rz(f,nodes,i,12),f.eq(tag,f.c(7))],"u32")
 f.br(f.eq(status,f.c(0)),"loop",[nodes,strings,count,plus(f,i,z(f,1))],"bad",[])
 f.block("done");f.ret(f.c(0));f.block("bad");f.ret(f.c(INVALID));p.append(f.end())
 return "\n".join(p)

def main():
 parser=argparse.ArgumentParser();parser.add_argument("--output",type=Path);a=parser.parse_args()
 target=a.output or Path(__file__).with_name("value_forest.hia")
 text=render();target.write_text(text)
 abi={"schema":"pipecat.hia.abi.v1","dependencies":["protocol/utf8"],"borrowed_exports":[{"name":"pc_value_forest_validate","max_extent":MAX}]}
 target.with_suffix(".abi.json").write_text(json.dumps(abi,indent=2)+"\n")
 print(json.dumps({"functions":text.count("\nfn "),"lines":len(text.splitlines()),"bytes":len(text.encode())}))
if __name__=="__main__":main()
