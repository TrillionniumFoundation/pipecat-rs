#!/usr/bin/env python3
"""Expand the native bounded AWS WebSocket presigning construction into HIA Core v8.

This deterministic macro writer handles only source layout and byte literals.
No Python crypto or request construction executes on the production path.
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


INVALID=0x80000001
SMALL=0x80000002
LARGE=0x80000003
ALLOCATION=0x80000004
MAX=1<<20
SCRATCH=4324
REPORT=80
KEYS=[b"X-Amz-Algorithm",b"X-Amz-Credential",b"X-Amz-Date",b"X-Amz-Expires",b"X-Amz-SignedHeaders",b"X-Amz-Security-Token"]
LITERALS={"get":b"GET\n","host_header":b"\nhost:","host_names":b"\n\nhost\n",
 "scope_tail":b"/transcribe/aws4_request","algorithm_value":b"AWS4-HMAC-SHA256",
 "expires":b"300","host_value":b"host","question":b"?","signature_query":b"&X-Amz-Signature="}
LITERALS.update({"key"+str(i):x for i,x in enumerate(KEYS)})
CT=["readbuf","readbuf","readbuf","u32","readbuf","readbuf","readbuf","readbuf","readbuf"]
QT=CT+["readbuf","readbuf"]
AT=QT+["mutbuf","mutbuf","mutbuf"]
MT=["readbuf","readbuf","readbuf","readbuf","u32","readbuf","readbuf"]
def lc(f,n):return f.c(n,"usize")
def ln(f,b):return f.op("buffer.len",[b],"usize")
def add(f,*xs,t="usize"):
 v=xs[0]
 for x in xs[1:]:v=f.add(v,x,t)
 return v
def get(f,b,p):return f.cast(f.call("_wp_get64",[b,p],"u64"),"usize")
def read(f,b):return f.op("borrow.read",[b],"readbuf")
def end(f,b):f.op("loan.end",[b])
def ap(f,s,d,p):return f.call("_sv_append",[s,d,p],"usize")
def lit(f,k,d,p):return f.call("_wp_lit_"+k,[d,p],"usize")
def svlit(f,k,d,p):return f.call("_sv_lit_"+k,[d,p],"usize")
def move(f,b,d,s,n):f.op("buffer.move_within",[b,d,s,n])
def put(f,b,p,v):f.call("_sv_put32",[b,lc(f,p),f.cast(v,"u32")])
def field(f,h,p):return f.cast(f.call("_sv_get32",[h,lc(f,p)],"u32"),"usize")
def desc(f,d,row,no,nl,vo,vl):
 p=f.mul(row,lc(f,32),"usize")
 for i,x in enumerate([no,nl,vo,vl]):f.call("_wp_put64",[d,f.add(p,lc(f,i*8),"usize"),f.cast(x,"u64")])
def dims(f,p,q):
 access,secret,token,present,region,time,host,path,url=p
 scope=add(f,lc(f,8+1+len(LITERALS["scope_tail"])),ln(f,region))
 canonical=add(f,lc(f,4+1+len(LITERALS["host_header"])+len(LITERALS["host_names"])+64),ln(f,path),q,ln(f,host))
 text=add(f,lc(f,len(b"AWS4-HMAC-SHA256\n")+16+1+1+64),scope)
 final=add(f,ln(f,url),lc(f,1+len(LITERALS["signature_query"])+64),q)
 sizes={"query":q,"emptyhash":lc(f,64),"canonical":canonical,"scope":scope,"text":text,"signature":lc(f,64),"url":final}
 off={};pos=lc(f,0)
 for k in ["query","emptyhash","canonical","scope","text","signature","url"]:
  off[k]=pos;pos=f.add(pos,sizes[k],"usize")
 names=f.sub(add(f,off["canonical"],canonical),lc(f,64+1+4),"usize")
 return sizes,off,pos,names
def render():
 parts=["hia-asm.v1 hepta.hia.program.v8 pipecat_aws_presign\n"]
 for k,value in LITERALS.items():
  f=F("_wp_lit_"+k,["mutbuf","usize"],"usize");d,p=f.p
  for i,b in enumerate(value):f.op("buffer.store",[d,f.add(p,lc(f,i),"usize"),f.c(b,"u8")])
  f.ret(f.add(p,lc(f,len(value)),"usize"));parts.append(f.end())
 f=F("_wp_get64",["readbuf","usize"],"u64");s,p=f.p;v=f.c(0,"u64")
 for i in range(8):
  b=f.cast(f.op("buffer.load",[s,f.add(p,lc(f,i),"usize")],"u8"),"u64")
  if i:b=f.op("int.shl.checked",[b,f.c(8*i,"u64")],"u64")
  v=f.op("bit.or",[v,b],"u64")
 f.ret(v);parts.append(f.end())
 f=F("_wp_put64",["mutbuf","usize","u64"],"");s,p,v=f.p
 for i in range(8):
  b=v if i==0 else f.op("int.shr.checked",[v,f.c(8*i,"u64")],"u64")
  f.op("buffer.store",[s,f.add(p,lc(f,i),"usize"),f.cast(b,"u8")])
 f.ret();parts.append(f.end())
 for ix,key in enumerate(KEYS):
  f=F("_wp_key"+str(ix),["readbuf","usize","usize"],"bool");s,p,n=f.p
  f.br(f.eq(n,lc(f,len(key))),"compare",[s,p],"no",[])
  s,p=f.block("compare",["readbuf","usize"]);checks=[]
  for i,b in enumerate(key):checks.append(f.eq(f.op("buffer.load",[s,f.add(p,lc(f,i),"usize")],"u8"),f.c(b,"u8")))
  f.ret(f.AND(*checks));f.block("no");f.ret(f.c(False,"bool"));parts.append(f.end())
 f=F("_wp_replaced",["readbuf","usize","usize","u32"],"bool");s,p,n,present=f.p
 checks=[f.call("_wp_key"+str(i),[s,p,n],"bool") for i in range(5)]
 checks.append(f.AND(f.eq(present,f.c(1)),f.call("_wp_key5",[s,p,n],"bool")))
 f.ret(f.OR(*checks));parts.append(f.end())
 f=F("_wp_components",CT,"u32");a,k,t,flag,region,time,host,path,url=f.p
 checks=[f.call("pc_aws_credentials_validate",[a,k,t,flag],"u32"),f.call("pc_aws_timestamp_validate",[time],"u32")]
 checks +=[f.call("pc_utf8_validate",[x],"u32") for x in (region,host,path,url)]
 f.ret(f.sel(f.AND(*(f.eq(x,f.c(0)) for x in checks)),f.c(0),f.c(INVALID)));parts.append(f.end())
 # A packed successful measure is count<<32 | merged-string-length.
 f=F("_wp_measure",MT,"u64");h,s,access,token,present,region,time=f.p
 valid=f.call("pc_aws_query_encoded_size",[h,s],"u32")
 f.br(f.cmp("lt",valid,f.c(0x80000000)),"initial",f.p,"invalid",[valid])
 h,s,access,token,present,region,time=f.block("initial",MT)
 scope=add(f,lc(f,8+1+len(LITERALS["scope_tail"])),ln(f,region))
 fixed=add(f,lc(f,sum(len(x) for x in KEYS[:5])+len(LITERALS["algorithm_value"])+1+16+3+4),ln(f,access),scope)
 tokenbytes=add(f,lc(f,len(KEYS[5])),ln(f,token))
 size=f.add(fixed,f.sel(f.eq(present,f.c(1)),tokenbytes,lc(f,0),"usize"),"usize")
 count=f.add(lc(f,5),f.cast(present,"usize"),"usize")
 f.j("loop",h,s,present,lc(f,0),count,size)
 ts=["readbuf","readbuf","u32","usize","usize","usize"]
 h,s,present,i,count,size=f.block("loop",ts)
 f.br(f.cmp("lt",i,ln(f,h)),"row",[h,s,present,i,count,size],"done",[count,size])
 h,s,present,i,count,size=f.block("row",ts)
 no=get(f,h,i);nl=get(f,h,f.add(i,lc(f,8),"usize"));vl=get(f,h,f.add(i,lc(f,24),"usize"))
 rep=f.call("_wp_replaced",[s,no,nl,present],"bool")
 count=f.add(count,f.sel(rep,lc(f,0),lc(f,1),"usize"),"usize")
 size=f.add(size,f.sel(rep,lc(f,0),f.add(nl,vl,"usize"),"usize"),"usize")
 f.j("loop",h,s,present,f.add(i,lc(f,32),"usize"),count,size)
 count,size=f.block("done",["usize","usize"])
 bad=f.OR(f.cmp("gt",count,lc(f,128)),f.cmp("gt",size,lc(f,MAX)))
 f.br(bad,"large",[],"pack",[count,size])
 count,size=f.block("pack",["usize","usize"])
 high=f.op("int.shl.checked",[f.cast(count,"u64"),f.c(32,"u64")],"u64")
 f.ret(f.op("bit.or",[high,f.cast(size,"u64")],"u64"))
 f.block("large");f.ret(f.c(LARGE,"u64"))
 code,=f.block("invalid",["u32"]);f.ret(f.cast(code,"u64"));parts.append(f.end())
 f=F("_wp_fill",MT+["mutbuf","mutbuf"],"");h,s,access,token,present,region,time,d,strings=f.p
 f.j("loop",*f.p,lc(f,0),lc(f,0),lc(f,0))
 ts=MT+["mutbuf","mutbuf","usize","usize","usize"]
 b=f.block("loop",ts);h,s,access,token,present,region,time,d,strings,i,row,pos=b
 f.br(f.cmp("lt",i,ln(f,h)),"row",b,"fixed",b[:9]+[row,pos])
 b=f.block("row",ts);h,s,access,token,present,region,time,d,strings,i,row,pos=b
 no=get(f,h,i);nl=get(f,h,f.add(i,lc(f,8),"usize"))
 rep=f.call("_wp_replaced",[s,no,nl,present],"bool")
 f.br(rep,"skip",b,"copy",b)
 b=f.block("skip",ts);h,s,access,token,present,region,time,d,strings,i,row,pos=b
 f.j("loop",*b[:9],f.add(i,lc(f,32),"usize"),row,pos)
 b=f.block("copy",ts);h,s,access,token,present,region,time,d,strings,i,row,pos=b
 no=get(f,h,i);nl=get(f,h,f.add(i,lc(f,8),"usize"));vo=get(f,h,f.add(i,lc(f,16),"usize"));vl=get(f,h,f.add(i,lc(f,24),"usize"))
 f.op("buffer.copy_range",[strings,s,pos,no,nl]);vout=f.add(pos,nl,"usize")
 f.op("buffer.copy_range",[strings,s,vout,vo,vl]);desc(f,d,row,pos,nl,vout,vl)
 f.j("loop",*b[:9],f.add(i,lc(f,32),"usize"),f.add(row,lc(f,1),"usize"),f.add(vout,vl,"usize"))
 b=f.block("fixed",MT+["mutbuf","mutbuf","usize","usize"]);h,s,access,token,present,region,time,d,strings,row,pos=b
 for ix in range(5):
  no=pos;pos=lit(f,"key"+str(ix),strings,pos);vo=pos
  if ix==0:pos=lit(f,"algorithm_value",strings,pos)
  elif ix==1:
   pos=ap(f,access,strings,pos);pos=svlit(f,"slash",strings,pos)
   f.op("buffer.copy_range",[strings,time,pos,lc(f,0),lc(f,8)]);pos=f.add(pos,lc(f,8),"usize")
   pos=svlit(f,"slash",strings,pos);pos=ap(f,region,strings,pos);pos=lit(f,"scope_tail",strings,pos)
  elif ix==2:pos=ap(f,time,strings,pos)
  elif ix==3:pos=lit(f,"expires",strings,pos)
  else:pos=lit(f,"host_value",strings,pos)
  desc(f,d,row,no,lc(f,len(KEYS[ix])),vo,f.sub(pos,vo,"usize"));row=f.add(row,lc(f,1),"usize")
 f.br(f.eq(present,f.c(1)),"token",[token,d,strings,row,pos],"done",[])
 token,d,strings,row,pos=f.block("token",["readbuf","mutbuf","mutbuf","usize","usize"])
 no=pos;pos=lit(f,"key5",strings,pos);vo=pos;pos=ap(f,token,strings,pos)
 desc(f,d,row,no,lc(f,len(KEYS[5])),vo,f.sub(pos,vo,"usize"));f.j("done")
 f.block("done");f.ret();parts.append(f.end())
 f=F("_wp_output_size",QT,"u32");p=f.p[:9];h,s=f.p[9:]
 q=f.call("pc_aws_query_encoded_size",[h,s],"u32")
 f.br(f.cmp("lt",q,f.c(0x80000000)),"size",p+[f.cast(q,"usize")],"bad",[q])
 b=f.block("size",CT+["usize"]);p=b[:9];q=b[9];sizes,off,total,names=dims(f,p,q)
 f.ret(f.sel(f.cmp("le",total,lc(f,MAX)),f.cast(total,"u32"),f.c(LARGE)))
 q,=f.block("bad",["u32"]);f.ret(q);parts.append(f.end())
 f=F("_wp_compute",AT,"u32");q=f.call("_wp_output_size",f.p[:11],"u32")
 f.br(f.cmp("lt",q,f.c(0x80000000)),"capacity",f.p+[q],"bad",[q])
 b=f.block("capacity",AT+["u32"]);out,scratch,report=b[11:14]
 ok=f.AND(f.cmp("ge",ln(f,out),f.cast(b[14],"usize")),f.cmp("ge",ln(f,scratch),lc(f,SCRATCH)),f.cmp("ge",ln(f,report),lc(f,REPORT)))
 f.br(ok,"compute",b[:14],"small",[])
 b=f.block("compute",AT);p=b[:9];access,secret,token,present,region,time,host,path,url=p;h,s=b[9:11];out,scratch,report=b[11:]
 q=f.cast(f.call("pc_aws_query_encode",[h,s,out],"u32"),"usize")
 sizes,off,total,names=dims(f,p,q)
 f.call("_sha256_init",[scratch]);f.call("_sv_finish_range",[time,lc(f,0),lc(f,0),scratch,f.c(0,"u64")])
 r=read(f,scratch);f.call("_sv_hex32",[r,lc(f,0),out,off["emptyhash"]],"usize");end(f,r)
 at=lit(f,"get",out,off["canonical"]);at=ap(f,path,out,at);at=svlit(f,"lf",out,at)
 move(f,out,at,off["query"],q);at=f.add(at,q,"usize");at=lit(f,"host_header",out,at);at=ap(f,host,out,at);at=lit(f,"host_names",out,at)
 move(f,out,at,off["emptyhash"],lc(f,64))
 at=off["scope"];f.op("buffer.copy_range",[out,time,at,lc(f,0),lc(f,8)]);at=f.add(at,lc(f,8),"usize")
 at=svlit(f,"slash",out,at);at=ap(f,region,out,at);lit(f,"scope_tail",out,at)
 r=read(f,out);f.call("_sha256_init",[scratch]);f.call("_sv_finish_range",[r,off["canonical"],sizes["canonical"],scratch,f.c(0,"u64")]);end(f,r)
 at=svlit(f,"algorithm",out,off["text"]);at=ap(f,time,out,at);at=svlit(f,"lf",out,at)
 move(f,out,at,off["scope"],sizes["scope"]);at=f.add(at,sizes["scope"],"usize");at=svlit(f,"lf",out,at)
 r=read(f,scratch);f.call("_sv_hex32",[r,lc(f,0),out,at],"usize");end(f,r)
 at=svlit(f,"key_prefix",scratch,lc(f,224));ap(f,secret,scratch,at)
 f.call("_sv_hmac",[time,lc(f,0),lc(f,8),scratch,lc(f,224),f.add(lc(f,4),ln(f,secret),"usize")])
 f.call("_sv_hmac",[region,lc(f,0),ln(f,region),scratch,lc(f,192),lc(f,32)])
 r=read(f,out);service=add(f,off["scope"],lc(f,8+1+1),ln(f,region))
 f.call("_sv_hmac",[r,service,lc(f,10),scratch,lc(f,192),lc(f,32)])
 request=f.sub(add(f,off["scope"],sizes["scope"]),lc(f,12),"usize")
 f.call("_sv_hmac",[r,request,lc(f,12),scratch,lc(f,192),lc(f,32)])
 f.call("_sv_hmac",[r,off["text"],sizes["text"],scratch,lc(f,192),lc(f,32)]);end(f,r)
 r=read(f,scratch);f.call("_sv_hex32",[r,lc(f,192),out,off["signature"]],"usize");end(f,r)
 at=ap(f,url,out,off["url"]);at=lit(f,"question",out,at)
 move(f,out,at,off["query"],q);at=f.add(at,q,"usize");at=lit(f,"signature_query",out,at);move(f,out,at,off["signature"],lc(f,64))
 put(f,report,0,total);put(f,report,4,f.op("int.div.checked",[ln(f,h),lc(f,32)],"usize"));put(f,report,8,lc(f,1));put(f,report,12,lc(f,0))
 for i,key in enumerate(["query","canonical","scope","text","signature","url","names","emptyhash"]):
  start,n=(names,lc(f,4)) if key=="names" else (off[key],sizes[key])
  put(f,report,16+8*i,start);put(f,report,20+8*i,n)
 f.op("buffer.fill_range",[scratch,lc(f,0),lc(f,SCRATCH),f.c(0,"u8")]);f.ret(f.c(0))
 q,=f.block("bad",["u32"]);f.ret(q)
 f.block("small");f.ret(f.c(SMALL));parts.append(f.end())
 # Merged query buffers are owned and all return paths release them.
 for sizeonly in (True,False):
  types=QT if sizeonly else AT;name="_wp_prepare_size" if sizeonly else "_wp_prepare"
  f=F(name,types,"u32");f.l[0]=f.l[0].replace("effects(read,write,trap)","effects(alloc,read,write,trap)")
  status=f.call("_wp_components",f.p[:9],"u32")
  f.br(f.eq(status,f.c(0)),"measure",f.p,"invalid",[])
  b=f.block("measure",types);access,secret,token,present,region,time,host,path,url=b[:9];h,s=b[9:11]
  packed=f.call("_wp_measure",[h,s,access,token,present,region,time],"u64")
  f.br(f.cmp("ge",packed,f.c(1<<32,"u64")),"allocate",b+[packed],"bad",[f.cast(packed,"u32")])
  b=f.block("allocate",types+["u64"]);packed=b[-1];b=b[:-1]
  count=f.cast(f.op("int.shr.checked",[packed,f.c(32,"u64")],"u64"),"usize")
  n=f.cast(f.cast(packed,"u32"),"usize");owners=[];success=[]
  for amount in [f.mul(count,lc(f,32),"usize"),n]:
   owner=f.var();ok=f.var();f.l.append("  "+owner+":buffer,"+ok+":bool = buffer.try_new("+amount+")")
   owners.append(owner);success.append(ok)
  f.br(f.AND(*success),"merge",b+owners,"allocation",owners)
  b=f.block("merge",types+["buffer","buffer"]);owners=b[-2:];b=b[:-2]
  access,secret,token,present,region,time,host,path,url=b[:9];h,s=b[9:11]
  dest=[f.op("borrow.mut",[x],"mutbuf") for x in owners]
  f.call("_wp_fill",[h,s,access,token,present,region,time]+dest)
  for x in dest:end(f,x)
  loans=[read(f,x) for x in owners];callargs=b[:9]+loans+([] if sizeonly else b[11:])
  result=f.call("_wp_output_size" if sizeonly else "_wp_compute",callargs,"u32")
  for x in loans:end(f,x)
  for owner in owners:
   w=f.op("borrow.mut",[owner],"mutbuf");f.op("buffer.fill",[w,f.c(0,"u8")]);end(f,w);f.op("owner.drop",[owner])
  f.ret(result)
  owners=f.block("allocation",["buffer","buffer"])
  for owner in owners:f.op("owner.drop",[owner])
  f.ret(f.c(ALLOCATION))
  code,=f.block("bad",["u32"]);f.ret(code);f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())
 f=F("_wp_fields",["readbuf","readbuf"],"u32");h,s=f.p
 f.br(f.eq(ln(f,h),lc(f,72)),"header",[h,s],"invalid",[])
 h,s=f.block("header",["readbuf","readbuf"]);flag=field(f,h,0);reserved=field(f,h,4)
 checks=[f.cmp("le",flag,lc(f,1)),f.eq(reserved,lc(f,0))]
 for i,cap in enumerate([256,4096,16384,MAX,16,MAX,MAX,MAX]):
  off=field(f,h,8+8*i);n=field(f,h,12+8*i)
  checks += [f.cmp("le",off,ln(f,s)),f.cmp("le",n,f.sub(ln(f,s),off,"usize")),f.cmp("le",n,lc(f,cap))]
 f.br(f.AND(*checks),"done",[],"invalid",[])
 f.block("done");f.ret(f.c(0));f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())
 for sizeonly in (True,False):
  types=["readbuf"]*4+([] if sizeonly else ["mutbuf"]*3)
  name="pc_aws_presign_size" if sizeonly else "pc_aws_presign"
  f=F(name,types,"u32");f.l[0]=f.l[0].replace("effects(read,write,trap)","effects(alloc,read,write,trap)")
  status=f.call("_wp_fields",f.p[:2],"u32")
  f.br(f.eq(status,f.c(0)),"allocate",f.p,"invalid",[])
  b=f.block("allocate",types);h,s=b[:2];owners=[];success=[]
  for i in range(8):
   n=field(f,h,12+8*i);owner=f.var();ok=f.var()
   f.l.append("  "+owner+":buffer,"+ok+":bool = buffer.try_new("+n+")");owners.append(owner);success.append(ok)
  f.br(f.AND(*success),"copy",b+owners,"allocation",owners)
  b=f.block("copy",types+["buffer"]*8);owners=b[-8:];b=b[:-8];h,s=b[:2]
  for i,owner in enumerate(owners):
   off=field(f,h,8+8*i);n=field(f,h,12+8*i);w=f.op("borrow.mut",[owner],"mutbuf")
   f.op("buffer.copy_range",[w,s,lc(f,0),off,n]);end(f,w)
  loans=[read(f,x) for x in owners];present=f.cast(field(f,h,0),"u32")
  callargs=loans[:3]+[present]+loans[3:]+b[2:]
  result=f.call("_wp_prepare_size" if sizeonly else "_wp_prepare",callargs,"u32")
  for x in loans:end(f,x)
  for owner in owners:
   w=f.op("borrow.mut",[owner],"mutbuf");f.op("buffer.fill",[w,f.c(0,"u8")]);end(f,w);f.op("owner.drop",[owner])
  f.ret(result)
  owners=f.block("allocation",["buffer"]*8)
  for owner in owners:f.op("owner.drop",[owner])
  f.ret(f.c(ALLOCATION));f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())
 for name,value in [("pc_aws_presign_scratch_bytes",SCRATCH),("pc_aws_presign_report_bytes",REPORT)]:
  f=F(name,[],"u32");f.ret(f.c(value));parts.append(f.end())
 return "\n".join(parts)
def abi():
 exports=["_auth_alnum","_auth_graphic","_auth_hex","_auth_region_byte","_auth_unreserved",
 "pc_sha256_scratch_bytes","pc_hmac_sha256_scratch_bytes","pc_aws_sigv4_scratch_bytes","pc_aws_sigv4_report_bytes",
 "pc_aws_presign_scratch_bytes","pc_aws_presign_report_bytes","pc_aws_presign_size","pc_aws_presign"]
 return dict(schema="pipecat.hia.abi.v1",dependencies=["protocol/aws_sigv4"],expected_exports=exports,
  borrowed_exports=[dict(name=n,max_extent=MAX) for n in ("pc_aws_presign_size","pc_aws_presign")])
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--check",action="store_true");a=p.parse_args()
 root=Path(__file__).resolve().parent
 files={root/"aws_presign.hia":render(),root/"aws_presign.abi.json":json.dumps(abi(),indent=2)+"\n"}
 for path,text in files.items():
  if a.check:
   if not path.exists() or path.read_text()!=text:raise SystemExit("generated file differs: "+str(path))
  else:path.write_text(text)
 print("PASS: deterministic AWS presign HIA expansion" if a.check else "wrote AWS presign HIA/ABI")
if __name__=="__main__":main()
