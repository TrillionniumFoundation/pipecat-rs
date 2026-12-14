#!/usr/bin/env python3
"""Expand the native collected-JSON Bedrock Converse text selection boundary."""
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
INVALID_LIMIT,INVALID_JSON,MISSING_CONTENT,OUTPUT_LIMIT,SMALL,ALLOC=range(0x80000501,0x80000507)
KEYS={1:b"output",2:b"message",3:b"content",4:b"text"}
def NF(name,types,ret="u32"):
 f=F(name,types,ret);f.l[0]=f.l[0].replace("effects(read,write,trap)","effects(alloc,read,write,trap)");return f
def z(f,x):return f.c(x,"usize")
def u(f,x):return f.c(x,"u64")
def n(f,s):return f.op("buffer.len",[s],"usize")
def b(f,s,i):return f.op("buffer.load",[s,i],"u8")
def plus(f,a,b):return f.add(a,b,"usize")
def r(f,x):return f.op("borrow.read",[x],"readbuf")
def w(f,x):return f.op("borrow.mut",[x],"mutbuf")
def end(f,x):f.op("loan.end",[x])
def read64(f,src,offset):
 value=u(f,0)
 for i in range(8):
  byte=f.cast(b(f,src,z(f,offset+i)),"u64")
  if i:byte=f.op("int.shl.checked",[byte,u(f,8*i)],"u64")
  value=f.op("bit.or",[value,byte],"u64")
 return value
def span(f,meta):
 at=f.cast(read64(f,meta,8),"usize");return at,plus(f,at,f.cast(read64(f,meta,16),"usize"))
def clear(f,owner):
 q=w(f,owner);f.op("buffer.fill",[q,f.c(0,"u8")]);end(f,q);f.op("owner.drop",[owner])
def alloc(f,length):
 owner,ok=f.var(),f.var();f.l.append("  "+owner+":buffer,"+ok+":bool = buffer.try_new("+length+")");return owner,ok
def render():
 parts=["hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_converse\n"]
 f=NF("_bc_get",["readbuf","usize","usize","u32","mutbuf"])
 src,start,stop,key,meta=f.p
 for code,value in KEYS.items():
  f.br(f.eq(key,f.c(code)),"key"+str(code),[src,start,stop,meta],"next"+str(code),[src,start,stop,key,meta])
  src,start,stop,key,meta=f.block("next"+str(code),["readbuf","usize","usize","u32","mutbuf"])
 f.ret(f.c(MISSING_CONTENT))
 for code,value in KEYS.items():
  src,start,stop,meta=f.block("key"+str(code),["readbuf","usize","usize","mutbuf"]);owner,ok=alloc(f,z(f,len(value)))
  f.br(ok,"write"+str(code),[src,start,stop,meta,owner],"allocation",[owner])
  src,start,stop,meta,owner=f.block("write"+str(code),["readbuf","usize","usize","mutbuf","buffer"]);q=w(f,owner)
  for i,byte in enumerate(value):f.op("buffer.store",[q,z(f,i),f.c(byte,"u8")])
  end(f,q);f.j("lookup",src,start,stop,meta,owner)
 src,start,stop,meta,owner=f.block("lookup",["readbuf","usize","usize","mutbuf","buffer"])
 q=r(f,owner);status=f.call("pc_json_object_get_range",[src,start,stop,q,meta],"u32");end(f,q);clear(f,owner);f.ret(status)
 owner,=f.block("allocation",["buffer"]);clear(f,owner);f.ret(f.c(ALLOC));parts.append(f.end())

 f=NF("_bc_find",["readbuf","u64","mutbuf"])
 src,limit,meta=f.p
 status=f.call("pc_json_value_validate",[src],"u32")
 f.br(f.cmp("lt",status,f.c(0x80000000)),"pointer",[src,limit,meta,z(f,0),n(f,src),f.c(1)],"invalid_json",[])
 src,limit,meta,start,stop,key=f.block("pointer",["readbuf","u64","mutbuf","usize","usize","u32"])
 status=f.call("_bc_get",[src,start,stop,key,meta],"u32")
 f.br(f.eq(status,f.c(0)),"kind",[src,limit,meta,key],"lookup_error",[status])
 src,limit,meta,key=f.block("kind",["readbuf","u64","mutbuf","u32"])
 wanted=f.sel(f.eq(key,f.c(3)),u(f,2),u(f,1),"u64")
 f.br(f.eq(read64(f,meta,0),wanted),"next",[src,limit,meta,key],"missing",[])
 src,limit,meta,key=f.block("next",["readbuf","u64","mutbuf","u32"]);start,stop=span(f,meta)
 f.br(f.eq(key,f.c(3)),"array",[src,limit,meta,start,stop],"pointer",[src,limit,meta,start,stop,f.add(key,f.c(1))])
 src,limit,meta,start,stop=f.block("array",["readbuf","u64","mutbuf","usize","usize"])
 at=f.cast(f.call("_pc_json_ws",[src,f.cast(plus(f,start,z(f,1)),"u64"),f.cast(stop,"u64")],"u64"),"usize")
 f.j("item",src,limit,meta,at,stop)
 src,limit,meta,at,stop=f.block("item",["readbuf","u64","mutbuf","usize","usize"])
 f.br(f.eq(b(f,src,at),f.c(93,"u8")),"none",[],"value",[src,limit,meta,at,stop])
 src,limit,meta,at,stop=f.block("value",["readbuf","u64","mutbuf","usize","usize"])
 nextvalue=f.call("_pc_json_value",[src,f.cast(at,"u64"),f.cast(stop,"u64"),u(f,2)],"u64")
 after=f.cast(f.op("bit.and",[nextvalue,u(f,0xffffffff)],"u64"),"usize")
 f.br(f.eq(b(f,src,at),f.c(123,"u8")),"text",[src,limit,meta,at,after,stop],"advance",[src,limit,meta,after,stop])
 src,limit,meta,at,after,stop=f.block("text",["readbuf","u64","mutbuf","usize","usize","usize"])
 status=f.call("_bc_get",[src,at,after,f.c(4),meta],"u32")
 f.br(f.eq(status,f.c(ALLOC)),"return",[status],"text_kind",[src,limit,meta,after,stop,status])
 src,limit,meta,after,stop,status=f.block("text_kind",["readbuf","u64","mutbuf","usize","usize","u32"])
 f.br(f.AND(f.eq(status,f.c(0)),f.eq(read64(f,meta,0),u(f,3))),"text_length",[src,limit,meta,after,stop],"advance",[src,limit,meta,after,stop])
 src,limit,meta,after,stop=f.block("text_length",["readbuf","u64","mutbuf","usize","usize"])
 start,endstring=span(f,meta);length=f.call("pc_json_string_unquote_range_len",[src,start,endstring],"u32")
 f.br(f.ne(length,f.c(0)),"limit",[limit,length],"advance",[src,limit,meta,after,stop])
 limit,length=f.block("limit",["u64","u32"]);f.ret(f.sel(f.cmp("le",f.cast(length,"u64"),limit),length,f.c(OUTPUT_LIMIT)))
 src,limit,meta,after,stop=f.block("advance",["readbuf","u64","mutbuf","usize","usize"])
 at=f.cast(f.call("_pc_json_ws",[src,f.cast(after,"u64"),f.cast(stop,"u64")],"u64"),"usize")
 comma=f.eq(b(f,src,at),f.c(44,"u8"))
 at=f.sel(comma,plus(f,at,z(f,1)),at,"usize");at=f.cast(f.call("_pc_json_ws",[src,f.cast(at,"u64"),f.cast(stop,"u64")],"u64"),"usize")
 f.j("item",src,limit,meta,at,stop)
 status,=f.block("lookup_error",["u32"]);f.ret(f.sel(f.eq(status,f.c(ALLOC)),status,f.c(MISSING_CONTENT)))
 f.block("missing");f.ret(f.c(MISSING_CONTENT));f.block("none");f.ret(f.c(0));f.block("invalid_json");f.ret(f.c(INVALID_JSON))
 status,=f.block("return",["u32"]);f.ret(status);parts.append(f.end())

 for measure in (True,False):
  types=["readbuf","u64"]+([] if measure else ["mutbuf"])
  f=NF("pc_bedrock_converse_text_size" if measure else "pc_bedrock_converse_text",types)
  args=f.p;src,limit=args[:2];f.br(f.ne(limit,u(f,0)),"allocate",args,"return",[f.c(INVALID_LIMIT)])
  args=f.block("allocate",types);owner,ok=alloc(f,z(f,32))
  f.br(ok,"find",args+[owner],"allocation",[owner])
  values=f.block("find",types+["buffer"]);args=values[:-1];owner=values[-1];src,limit=args[:2]
  q=w(f,owner);status=f.call("_bc_find",[src,limit,q],"u32");end(f,q)
  if measure:clear(f,owner);f.ret(status)
  else:
   f.br(f.AND(f.cmp("gt",status,f.c(0)),f.cmp("lt",status,f.c(0x80000000))),"capacity",args+[owner,status],"done",[owner,status])
   src,limit,out,owner,status=f.block("capacity",types+["buffer","u32"])
   f.br(f.cmp("ge",n(f,out),f.cast(status,"usize")),"decode",[src,out,owner],"done",[owner,f.c(SMALL)])
   src,out,owner=f.block("decode",["readbuf","mutbuf","buffer"])
   q=r(f,owner);start,stop=span(f,q);end(f,q)
   status=f.call("pc_json_string_unquote_range",[src,start,stop,out],"u32");clear(f,owner);f.ret(status)
   owner,status=f.block("done",["buffer","u32"]);clear(f,owner);f.ret(status)
  owner,=f.block("allocation",["buffer"]);clear(f,owner);f.ret(f.c(ALLOC))
  status,=f.block("return",["u32"]);f.ret(status);parts.append(f.end())
 return "\n".join(parts)
def abi():
 return dict(schema="pipecat.hia.abi.v1",dependencies=["protocol/json_access","protocol/json_string"],
  borrowed_exports=[dict(name=name,max_extent=MAX) for name in ("pc_bedrock_converse_text_size","pc_bedrock_converse_text")])
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--check",action="store_true");a=p.parse_args();root=Path(__file__).resolve().parent
 files={root/"bedrock_converse.hia":render(),root/"bedrock_converse.abi.json":json.dumps(abi(),indent=2)+"\n"}
 for path,text in files.items():
  if a.check:
   if not path.exists() or path.read_text()!=text:raise SystemExit("generated file differs: "+str(path))
  else:path.write_text(text)
 print("PASS: deterministic native Bedrock Converse expansion" if a.check else "wrote native Bedrock Converse HIA/ABI")
if __name__=="__main__":main()
