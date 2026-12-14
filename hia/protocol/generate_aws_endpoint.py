#!/usr/bin/env python3
"""Expand AWS endpoint admission and planning into explicit HIA Core v8.

This is a build-time macro writer, never a runtime digest implementation.
The emitted source is committed and is independently compiled by the pinned
HIA direct backend. --check verifies deterministic source/ABI regeneration.
"""
from pathlib import Path
import argparse
import json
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
INVALID=0x80000001
SMALL=0x80000002
ROUTE=0x80000003
TARGET=0x80000004
LARGE=0x80000005
PREFIX={1:b"https://polly.",2:b"wss://transcribestreaming.",3:b"https://bedrock-runtime."}
PATHS={1:b"/v1/speech",2:b"/stream-transcription-websocket",3:b"/"}
LITS={"http":b"http","https":b"https","ws":b"ws","wss":b"wss"}
for provider in (1,2,3):
 LITS["prefix"+str(provider)]=PREFIX[provider];LITS["path"+str(provider)]=PATHS[provider]
 for china in (0,1):
  LITS["suffix"+str(provider)+str(china)]=b".amazonaws.com"+(b".cn" if china else b"")+(b":8443" if provider==2 else b"")+PATHS[provider]
def z(f,n):return f.c(n,"usize")
def ln(f,b):return f.op("buffer.len",[b],"usize")
def load(f,s,p):return f.op("buffer.load",[s,p],"u8")
def eq_lit(f,key,s):return f.call("_ae_match_"+key,[s,z(f,0),ln(f,s)],"bool")
def put(f,d,p,v):f.call("_ae_put32",[d,z(f,p),v])
def render():
 parts=["hia-asm.v1 hepta.hia.program.v8 pipecat_aws_endpoint\n"]
 for key,value in LITS.items():
  f=F("_ae_match_"+key,["readbuf","usize","usize"],"bool");s,start,stop=f.p
  ok=f.AND(f.cmp("le",start,stop),f.cmp("le",stop,ln(f,s)),f.eq(f.sub(stop,start,"usize"),z(f,len(value))))
  f.br(ok,"bytes",[s,start],"no",[])
  s,start=f.block("bytes",["readbuf","usize"])
  f.ret(f.AND(*(f.eq(load(f,s,f.add(start,z(f,i),"usize")),f.c(b,"u8")) for i,b in enumerate(value))))
  f.block("no");f.ret(f.c(False,"bool"));parts.append(f.end())
  if key.startswith(("prefix","suffix")):
   f=F("_ae_write_"+key,["mutbuf","usize"],"usize");d,p=f.p
   for i,b in enumerate(value):f.op("buffer.store",[d,f.add(p,z(f,i),"usize"),f.c(b,"u8")])
   f.ret(f.add(p,z(f,len(value)),"usize"));parts.append(f.end())
 f=F("_ae_put32",["mutbuf","usize","u32"],"");d,p,v=f.p
 for i in range(4):
  b=v if i==0 else f.op("int.shr.checked",[v,f.c(8*i)],"u32")
  f.op("buffer.store",[d,f.add(p,z(f,i),"usize"),f.cast(b,"u8")])
 f.ret();parts.append(f.end())
 f=F("_ae_range_equal",["readbuf","usize","readbuf"],"bool");a,start,b=f.p
 valid=f.AND(f.cmp("le",start,ln(f,a)),f.cmp("le",ln(f,b),f.sub(ln(f,a),start,"usize")))
 f.br(valid,"loop",[a,start,b,z(f,0)],"no",[])
 a,start,b,i=f.block("loop",["readbuf","usize","readbuf","usize"])
 f.br(f.cmp("lt",i,ln(f,b)),"byte",[a,start,b,i],"yes",[])
 a,start,b,i=f.block("byte",["readbuf","usize","readbuf","usize"])
 f.br(f.eq(load(f,a,f.add(start,i,"usize")),load(f,b,i)),"loop",[a,start,b,f.add(i,z(f,1),"usize")],"no",[])
 f.block("yes");f.ret(f.c(True,"bool"));f.block("no");f.ret(f.c(False,"bool"));parts.append(f.end())
 f=F("_ae_equal",["readbuf","readbuf"],"bool");a,b=f.p
 f.ret(f.AND(f.eq(ln(f,a),ln(f,b)),f.call("_ae_range_equal",[a,z(f,0),b],"bool")));parts.append(f.end())
 # Strict decimal IPv4: bit32 denotes invalid text.
 f=F("_ae_ipv4",["readbuf","usize","usize"],"u64");s,start,stop=f.p
 valid=f.AND(f.cmp("le",start,stop),f.cmp("le",stop,ln(f,s)))
 f.br(valid,"loop",[s,stop,start,f.c(0),f.c(0),f.c(0),f.c(0)],"invalid",[])
 ts=["readbuf","usize","usize","u32","u32","u32","u32"]
 s,stop,i,groups,acc,value,digits=f.block("loop",ts)
 f.br(f.cmp("lt",i,stop),"byte",[s,stop,i,groups,acc,value,digits],"finish",[groups,acc,value,digits])
 s,stop,i,groups,acc,value,digits=f.block("byte",ts);c=load(f,s,i)
 f.br(f.eq(c,f.c(46,"u8")),"dot",[s,stop,i,groups,acc,value,digits],"digit",[s,stop,i,groups,acc,value,digits,c])
 s,stop,i,groups,acc,value,digits=f.block("dot",ts)
 ok=f.AND(f.cmp("gt",digits,f.c(0)),f.cmp("lt",groups,f.c(3)))
 addr=f.op("bit.or",[f.op("int.shl.checked",[acc,f.c(8)],"u32"),value],"u32")
 f.br(ok,"loop",[s,stop,f.add(i,z(f,1),"usize"),f.add(groups,f.c(1)),addr,f.c(0),f.c(0)],"invalid",[])
 s,stop,i,groups,acc,value,digits,c=f.block("digit",ts+["u8"])
 numeric=f.AND(f.cmp("ge",c,f.c(48,"u8")),f.cmp("le",c,f.c(57,"u8")))
 leading=f.AND(f.cmp("gt",digits,f.c(0)),f.eq(value,f.c(0)))
 new=f.add(f.mul(value,f.c(10)),f.sub(f.cast(c,"u32"),f.c(48)))
 ok=f.AND(numeric,f.cmp("lt",digits,f.c(3)),f.op("bool.not",[leading],"bool"),f.cmp("le",new,f.c(255)))
 f.br(ok,"loop",[s,stop,f.add(i,z(f,1),"usize"),groups,acc,new,f.add(digits,f.c(1))],"invalid",[])
 groups,acc,value,digits=f.block("finish",["u32"]*4)
 ok=f.AND(f.eq(groups,f.c(3)),f.cmp("gt",digits,f.c(0)))
 addr=f.op("bit.or",[f.op("int.shl.checked",[acc,f.c(8)],"u32"),value],"u32")
 f.ret(f.sel(ok,f.cast(addr,"u64"),f.c(1<<32,"u64"),"u64"))
 f.block("invalid");f.ret(f.c(1<<32,"u64"));parts.append(f.end())

 # IPv6 loopback requires zero prefix words and the final word one.
 f=F("_ae_ipv6_loopback",["readbuf","usize","usize"],"bool");s,start,stop=f.p
 valid=f.AND(f.cmp("lt",start,stop),f.cmp("le",stop,ln(f,s)))
 f.br(valid,"last",[s,start,stop],"no",[])
 s,start,stop=f.block("last",["readbuf","usize","usize"])
 f.br(f.eq(load(f,s,f.sub(stop,z(f,1),"usize")),f.c(49,"u8")),"first",[s,start,stop],"no",[])
 s,start,stop=f.block("first",["readbuf","usize","usize"]);c=load(f,s,start)
 f.br(f.eq(c,f.c(58,"u8")),"leading",[s,start,stop],"token",[s,stop,start,start,f.c(0),f.c(False,"bool"),f.c(0),f.c(0)])
 s,start,stop=f.block("leading",["readbuf","usize","usize"]);n=f.add(start,z(f,1),"usize")
 f.br(f.cmp("lt",n,stop),"double",[s,start,stop,n],"no",[])
 s,start,stop,n=f.block("double",["readbuf","usize","usize","usize"]);first=f.add(start,z(f,2),"usize")
 f.br(f.eq(load(f,s,n),f.c(58,"u8")),"token",[s,stop,first,first,f.c(0),f.c(True,"bool"),f.c(0),f.c(0)],"no",[])
 ts=["readbuf","usize","usize","usize","u32","bool","u32","u32"]
 b=f.block("token",ts);s,stop,start,i,groups,compressed,value,digits=b
 f.br(f.cmp("lt",i,stop),"byte",b,"finish",[groups,compressed,value,digits])
 b=f.block("byte",ts);s,stop,start,i,groups,compressed,value,digits=b;c=load(f,s,i)
 f.br(f.eq(c,f.c(46,"u8")),"ipv4",[s,start,stop,groups,compressed],"notdot",b+[c])
 s,start,stop,groups,compressed=f.block("ipv4",["readbuf","usize","usize","u32","bool"])
 addr=f.call("_ae_ipv4",[s,start,stop],"u64");count=f.add(groups,f.c(2))
 countok=f.sel(compressed,f.cmp("lt",count,f.c(8)),f.eq(count,f.c(8)),"bool")
 f.ret(f.AND(f.eq(addr,f.c(1,"u64")),countok))
 b=f.block("notdot",ts+["u8"]);s,stop,start,i,groups,compressed,value,digits,c=b
 f.br(f.eq(c,f.c(58,"u8")),"colon",b[:8],"hex",b)
 b=f.block("hex",ts+["u8"]);s,stop,start,i,groups,compressed,value,digits,c=b
 d=f.AND(f.cmp("ge",c,f.c(48,"u8")),f.cmp("le",c,f.c(57,"u8")))
 lo=f.AND(f.cmp("ge",c,f.c(97,"u8")),f.cmp("le",c,f.c(102,"u8")))
 hi=f.AND(f.cmp("ge",c,f.c(65,"u8")),f.cmp("le",c,f.c(70,"u8")))
 digit=f.sel(d,f.sub(f.cast(c,"u32"),f.c(48)),f.sel(lo,f.sub(f.cast(c,"u32"),f.c(87)),f.sub(f.cast(c,"u32"),f.c(55))))
 ok=f.AND(f.OR(d,lo,hi),f.cmp("lt",digits,f.c(4)))
 f.br(ok,"token",[s,stop,start,f.add(i,z(f,1),"usize"),groups,compressed,f.add(f.mul(value,f.c(16)),digit),f.add(digits,f.c(1))],"no",[])
 b=f.block("colon",ts);s,stop,start,i,groups,compressed,value,digits=b;n=f.add(i,z(f,1),"usize")
 ok=f.AND(f.cmp("gt",digits,f.c(0)),f.eq(value,f.c(0)),f.cmp("lt",groups,f.c(7)),f.cmp("lt",n,stop))
 f.br(ok,"separator",[s,stop,n,f.add(groups,f.c(1)),compressed],"no",[])
 s,stop,n,groups,compressed=f.block("separator",["readbuf","usize","usize","u32","bool"])
 double=f.eq(load(f,s,n),f.c(58,"u8"))
 f.br(double,"compress",[s,stop,n,groups,compressed],"token",[s,stop,n,n,groups,compressed,f.c(0),f.c(0)])
 s,stop,n,groups,compressed=f.block("compress",["readbuf","usize","usize","u32","bool"]);n=f.add(n,z(f,1),"usize")
 ok=f.AND(f.op("bool.not",[compressed],"bool"),f.cmp("lt",n,stop))
 f.br(ok,"token",[s,stop,n,n,groups,f.c(True,"bool"),f.c(0),f.c(0)],"no",[])
 groups,compressed,value,digits=f.block("finish",["u32","bool","u32","u32"]);count=f.add(groups,f.c(1))
 countok=f.sel(compressed,f.cmp("lt",count,f.c(8)),f.eq(count,f.c(8)),"bool")
 f.ret(f.AND(f.cmp("gt",digits,f.c(0)),f.eq(value,f.c(1)),countok))
 f.block("no");f.ret(f.c(False,"bool"));parts.append(f.end())

 f=F("pc_aws_loopback_literal",["readbuf"],"u32");s,=f.p;f.j("left",s,z(f,0),ln(f,s))
 s,start,stop=f.block("left",["readbuf","usize","usize"]);f.br(f.cmp("lt",start,stop),"leftbyte",[s,start,stop],"no",[])
 s,start,stop=f.block("leftbyte",["readbuf","usize","usize"]);c=load(f,s,start)
 trim=f.OR(f.eq(c,f.c(91,"u8")),f.eq(c,f.c(93,"u8")))
 f.br(trim,"left",[s,f.add(start,z(f,1),"usize"),stop],"right",[s,start,stop])
 s,start,stop=f.block("right",["readbuf","usize","usize"]);f.br(f.cmp("lt",start,stop),"rightbyte",[s,start,stop],"no",[])
 s,start,stop=f.block("rightbyte",["readbuf","usize","usize"]);n=f.sub(stop,z(f,1),"usize");c=load(f,s,n)
 trim=f.OR(f.eq(c,f.c(91,"u8")),f.eq(c,f.c(93,"u8")))
 f.br(trim,"right",[s,start,n],"scan",[s,start,stop,start])
 s,start,stop,i=f.block("scan",["readbuf","usize","usize","usize"])
 f.br(f.cmp("lt",i,stop),"scanbyte",[s,start,stop,i],"ipv4",[s,start,stop])
 s,start,stop,i=f.block("scanbyte",["readbuf","usize","usize","usize"])
 f.br(f.eq(load(f,s,i),f.c(58,"u8")),"ipv6",[s,start,stop],"scan",[s,start,stop,f.add(i,z(f,1),"usize")])
 s,start,stop=f.block("ipv4",["readbuf","usize","usize"]);addr=f.call("_ae_ipv4",[s,start,stop],"u64")
 top=f.op("int.shr.checked",[addr,f.c(24,"u64")],"u64")
 f.ret(f.sel(f.eq(top,f.c(127,"u64")),f.c(1),f.c(0)))
 s,start,stop=f.block("ipv6",["readbuf","usize","usize"]);v=f.call("_ae_ipv6_loopback",[s,start,stop],"bool")
 f.ret(f.sel(v,f.c(1),f.c(0)));f.block("no");f.ret(f.c(0));parts.append(f.end())
 f=F("_ae_scheme",["readbuf","u32"],"bool");s,ws=f.p
 web=f.OR(eq_lit(f,"ws",s),eq_lit(f,"wss",s));http=f.OR(eq_lit(f,"http",s),eq_lit(f,"https",s))
 f.ret(f.sel(f.eq(ws,f.c(1)),web,http,"bool"));parts.append(f.end())
 f=F("_ae_flags",["readbuf","u32"],"bool");host,flags=f.p
 has=f.ne(f.op("bit.and",[flags,f.c(16)],"u32"),f.c(0))
 f.ret(f.AND(f.cmp("le",flags,f.c(31)),f.OR(has,f.eq(ln(f,host),z(f,0)))));parts.append(f.end())
 f=F("pc_aws_endpoint_admit",["readbuf"]*6+["u32","u32"],"u32")
 value,expected,required,scheme,host,path,flags,ws=f.p
 checks=[f.eq(f.call("pc_utf8_validate",[x],"u32"),f.c(0)) for x in f.p[:6]]
 valid=f.AND(*checks,f.call("_ae_flags",[host,flags],"bool"),f.cmp("le",ws,f.c(1)))
 f.br(valid,"route",f.p,"invalid",[])
 value,expected,required,scheme,host,path,flags,ws=f.block("route",["readbuf"]*6+["u32","u32"])
 good=f.AND(f.eq(f.op("bit.and",[flags,f.c(15)],"u32"),f.c(0)),f.call("_ae_equal",[path,required],"bool"))
 f.br(good,"target",[value,expected,scheme,host,flags,ws],"routebad",[])
 value,expected,scheme,host,flags,ws=f.block("target",["readbuf"]*4+["u32","u32"])
 exact=f.call("_ae_equal",[value,expected],"bool")
 local=f.AND(f.ne(f.op("bit.and",[flags,f.c(16)],"u32"),f.c(0)),f.eq(f.call("pc_aws_loopback_literal",[host],"u32"),f.c(1)),f.call("_ae_scheme",[scheme,ws],"bool"))
 f.ret(f.sel(f.OR(exact,local),f.c(0),f.c(TARGET)))
 f.block("routebad");f.ret(f.c(ROUTE));f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())

 f=F("pc_aws_regional_endpoint_size",["readbuf","u32"],"u32");region,provider=f.p
 ok=f.AND(f.eq(f.call("pc_aws_region_validate",[region],"u32"),f.c(0)),f.cmp("ge",provider,f.c(1)),f.cmp("le",provider,f.c(3)))
 f.br(ok,"size",[region,provider],"invalid",[])
 region,provider=f.block("size",["readbuf","u32"]);china=f.call("_auth_china",[region],"bool")
 vals=[]
 for provider_id in (1,2,3):
  small=len(PREFIX[provider_id])+len(LITS["suffix"+str(provider_id)+"0"])
  vals.append(f.sel(china,f.c(small+3),f.c(small)))
 fixed=f.sel(f.eq(provider,f.c(1)),vals[0],f.sel(f.eq(provider,f.c(2)),vals[1],vals[2]))
 f.ret(f.add(fixed,f.cast(ln(f,region),"u32")))
 f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())
 f=F("pc_aws_regional_endpoint",["readbuf","u32","mutbuf","mutbuf"],"u32");region,provider,out,report=f.p
 size=f.call("pc_aws_regional_endpoint_size",[region,provider],"u32")
 f.br(f.cmp("lt",size,f.c(0x80000000)),"capacity",f.p+[size],"bad",[size])
 region,provider,out,report,size=f.block("capacity",["readbuf","u32","mutbuf","mutbuf","u32"])
 ok=f.AND(f.cmp("ge",ln(f,out),f.cast(size,"usize")),f.cmp("ge",ln(f,report),z(f,16)))
 f.br(ok,"dispatch",[region,provider,out,report,size],"small",[])
 region,provider,out,report,size=f.block("dispatch",["readbuf","u32","mutbuf","mutbuf","u32"])
 f.br(f.eq(provider,f.c(1)),"p1",[region,out,report,size],"other",[region,provider,out,report,size])
 region,provider,out,report,size=f.block("other",["readbuf","u32","mutbuf","mutbuf","u32"])
 f.br(f.eq(provider,f.c(2)),"p2",[region,out,report,size],"p3",[region,out,report,size])
 for provider_id in (1,2,3):
  region,out,report,size=f.block("p"+str(provider_id),["readbuf","mutbuf","mutbuf","u32"])
  pos=f.call("_ae_write_prefix"+str(provider_id),[out,z(f,0)],"usize")
  f.op("buffer.copy_range",[out,region,pos,z(f,0),ln(f,region)]);pos=f.add(pos,ln(f,region),"usize")
  china=f.call("_auth_china",[region],"bool")
  f.br(china,"cn"+str(provider_id),[out,report,size,pos],"global"+str(provider_id),[out,report,size,pos])
  for cn,label in [(1,"cn"),(0,"global")]:
   out,report,size,pos=f.block(label+str(provider_id),["mutbuf","mutbuf","u32","usize"])
   f.call("_ae_write_suffix"+str(provider_id)+str(cn),[out,pos],"usize")
   put(f,report,0,size);put(f,report,4,f.sub(size,f.c(len(PATHS[provider_id]))));put(f,report,8,f.c(len(PATHS[provider_id])));put(f,report,12,f.c(int(provider_id==2)))
   f.ret(size)
 size,=f.block("bad",["u32"]);f.ret(size)
 f.block("small");f.ret(f.c(SMALL));parts.append(f.end())
 f=F("_ae_provider_path",["readbuf","u32"],"bool");path,provider=f.p
 vals=[eq_lit(f,"path"+str(i),path) for i in (1,2,3)]
 f.ret(f.sel(f.eq(provider,f.c(1)),vals[0],f.sel(f.eq(provider,f.c(2)),vals[1],vals[2],"bool"),"bool"));parts.append(f.end())
 f=F("_ae_regional_match",["readbuf","readbuf","u32"],"bool");value,region,provider=f.p
 size=f.call("pc_aws_regional_endpoint_size",[region,provider],"u32")
 ok=f.AND(f.cmp("lt",size,f.c(0x80000000)),f.eq(ln(f,value),f.cast(size,"usize")))
 f.br(ok,"dispatch",[value,region,provider],"no",[])
 value,region,provider=f.block("dispatch",["readbuf","readbuf","u32"])
 f.br(f.eq(provider,f.c(1)),"p1",[value,region],"other",[value,region,provider])
 value,region,provider=f.block("other",["readbuf","readbuf","u32"])
 f.br(f.eq(provider,f.c(2)),"p2",[value,region],"p3",[value,region])
 for p in (1,2,3):
  value,region=f.block("p"+str(p),["readbuf","readbuf"])
  prefix=f.call("_ae_match_prefix"+str(p),[value,z(f,0),z(f,len(PREFIX[p]))],"bool")
  equal=f.call("_ae_range_equal",[value,z(f,len(PREFIX[p])),region],"bool")
  at=f.add(z(f,len(PREFIX[p])),ln(f,region),"usize");china=f.call("_auth_china",[region],"bool")
  glob=f.call("_ae_match_suffix"+str(p)+"0",[value,at,ln(f,value)],"bool")
  cn=f.call("_ae_match_suffix"+str(p)+"1",[value,at,ln(f,value)],"bool")
  f.ret(f.AND(prefix,equal,f.sel(china,cn,glob,"bool")))
 f.block("no");f.ret(f.c(False,"bool"));parts.append(f.end())
 f=F("pc_aws_provider_endpoint_admit",["readbuf"]*5+["u32","u32"],"u32")
 value,region,scheme,host,path,flags,provider=f.p
 checks=[f.eq(f.call("pc_utf8_validate",[x],"u32"),f.c(0)) for x in (value,scheme,host,path)]
 ok=f.AND(*checks,f.eq(f.call("pc_aws_region_validate",[region],"u32"),f.c(0)),f.call("_ae_flags",[host,flags],"bool"),f.cmp("ge",provider,f.c(1)),f.cmp("le",provider,f.c(3)))
 f.br(ok,"route",f.p,"invalid",[])
 value,region,scheme,host,path,flags,provider=f.block("route",["readbuf"]*5+["u32","u32"])
 good=f.AND(f.eq(f.op("bit.and",[flags,f.c(15)],"u32"),f.c(0)),f.call("_ae_provider_path",[path,provider],"bool"))
 f.br(good,"target",[value,region,scheme,host,flags,provider],"routebad",[])
 value,region,scheme,host,flags,provider=f.block("target",["readbuf"]*4+["u32","u32"])
 exact=f.call("_ae_regional_match",[value,region,provider],"bool");ws=f.sel(f.eq(provider,f.c(2)),f.c(1),f.c(0))
 local=f.AND(f.ne(f.op("bit.and",[flags,f.c(16)],"u32"),f.c(0)),f.eq(f.call("pc_aws_loopback_literal",[host],"u32"),f.c(1)),f.call("_ae_scheme",[scheme,ws],"bool"))
 f.ret(f.sel(f.OR(exact,local),f.c(0),f.c(TARGET)))
 f.block("routebad");f.ret(f.c(ROUTE));f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())

 f=F("_ae_port_digits",["u32"],"u32");port,=f.p;count=f.c(1)
 for threshold,digits in [(10,2),(100,3),(1000,4),(10000,5)]:count=f.sel(f.cmp("ge",port,f.c(threshold)),f.c(digits),count)
 f.ret(count);parts.append(f.end())
 f=F("pc_aws_host_size",["readbuf","u32","u32","u32"],"u32");host,hp,port,pp=f.p
 ok=f.AND(f.eq(f.call("pc_utf8_validate",[host],"u32"),f.c(0)),f.cmp("le",hp,f.c(1)),f.cmp("le",pp,f.c(1)),f.cmp("le",port,f.c(65535)),f.OR(f.eq(hp,f.c(1)),f.eq(ln(f,host),z(f,0))),f.OR(f.eq(pp,f.c(1)),f.eq(port,f.c(0))))
 f.br(ok,"size",f.p,"invalid",[])
 host,hp,port,pp=f.block("size",["readbuf","u32","u32","u32"])
 extra=f.add(f.call("_ae_port_digits",[port],"u32"),f.c(1))
 size=f.add(f.cast(ln(f,host),"u32"),f.sel(f.eq(pp,f.c(1)),extra,f.c(0)))
 f.ret(f.sel(f.cmp("le",size,f.c(MAX)),size,f.c(LARGE)))
 f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())
 f=F("pc_aws_host",["readbuf","u32","u32","u32","mutbuf"],"u32");host,hp,port,pp,out=f.p
 size=f.call("pc_aws_host_size",f.p[:4],"u32")
 f.br(f.cmp("lt",size,f.c(0x80000000)),"capacity",f.p+[size],"bad",[size])
 host,hp,port,pp,out,size=f.block("capacity",["readbuf","u32","u32","u32","mutbuf","u32"])
 f.br(f.cmp("ge",ln(f,out),f.cast(size,"usize")),"copy",[host,port,pp,out,size],"small",[])
 host,port,pp,out,size=f.block("copy",["readbuf","u32","u32","mutbuf","u32"])
 f.op("buffer.copy_range",[out,host,z(f,0),z(f,0),ln(f,host)])
 f.br(f.eq(pp,f.c(1)),"port",[out,ln(f,host),port,size],"done",[size])
 out,pos,port,size=f.block("port",["mutbuf","usize","u32","u32"])
 f.op("buffer.store",[out,pos,f.c(58,"u8")])
 n=f.call("_ae_port_digits",[port],"u32");f.j("digits",out,f.cast(size,"usize"),port,n,size)
 out,end,port,n,size=f.block("digits",["mutbuf","usize","u32","u32","u32"])
 digit=f.op("int.rem.checked",[port,f.c(10)],"u32");end=f.sub(end,z(f,1),"usize")
 f.op("buffer.store",[out,end,f.cast(f.add(digit,f.c(48)),"u8")])
 port=f.op("int.div.checked",[port,f.c(10)],"u32");n=f.sub(n,f.c(1))
 f.br(f.cmp("gt",n,f.c(0)),"digits",[out,end,port,n,size],"done",[size])
 size,=f.block("done",["u32"]);f.ret(size)
 size,=f.block("bad",["u32"]);f.ret(size);f.block("small");f.ret(f.c(SMALL));parts.append(f.end())
 return "\n".join(parts)
def abi():
 names=["pc_aws_loopback_literal","pc_aws_endpoint_admit","pc_aws_regional_endpoint_size","pc_aws_regional_endpoint","pc_aws_provider_endpoint_admit","pc_aws_host_size","pc_aws_host"]
 return dict(schema="pipecat.hia.abi.v1",dependencies=["protocol/aws_auth"],
  expected_exports=["_auth_alnum","_auth_graphic","_auth_hex","_auth_region_byte","_auth_unreserved","_ae_port_digits"]+names,
  borrowed_exports=[dict(name=n,max_extent=MAX) for n in names])
def main():
 p=argparse.ArgumentParser();p.add_argument("--check",action="store_true");a=p.parse_args();root=Path(__file__).resolve().parent
 files={root/"aws_endpoint.hia":render(),root/"aws_endpoint.abi.json":json.dumps(abi(),indent=2)+"\n"}
 for path,text in files.items():
  if a.check:
   if not path.exists() or path.read_text()!=text:raise SystemExit("generated file differs: "+str(path))
  else:path.write_text(text)
 print("PASS: deterministic AWS endpoint HIA expansion" if a.check else "wrote AWS endpoint HIA/ABI")
if __name__=="__main__":main()
