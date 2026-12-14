#!/usr/bin/env python3
"""Expand the native bounded AWS POST signing construction into HIA Core v8.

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
MAX=1<<20
SCRATCH=4324
REPORT=80
BASE_NAMES=b"content-type;host;x-amz-content-sha256;x-amz-date"
TOKEN_NAME=b";x-amz-security-token"
LITERALS={
 "post":b"POST\n","blank":b"\n\n","lf":b"\n","slash":b"/",
 "headers0":b"content-type:application/json\nhost:",
 "hash_header":b"\nx-amz-content-sha256:","date_header":b"\nx-amz-date:",
 "token_header":b"x-amz-security-token:",
 "names":BASE_NAMES,"token_name":TOKEN_NAME,
 "request":b"/aws4_request","algorithm":b"AWS4-HMAC-SHA256\n",
 "authorization":b"AWS4-HMAC-SHA256 Credential=",
 "signed":b", SignedHeaders=","signature":b", Signature=",
 "authorization_header":b"authorization:","key_prefix":b"AWS4",
}
TYPES=["readbuf","readbuf","readbuf","u32","readbuf","readbuf","readbuf","readbuf","readbuf"]
ALLTYPES=TYPES+["readbuf","mutbuf","mutbuf","mutbuf"]
NAMES=["access","secret","token","present","region","service","time","host","uri"]

def plus(f,*xs,t="usize"):
 v=xs[0]
 for x in xs[1:]:v=f.add(v,x,t)
 return v
def lc(f,v):return f.c(v,"usize")
def length(f,s):return f.op("buffer.len",[s],"usize")
def append(f,s,d,p):return f.call("_sv_append",[s,d,p],"usize")
def lit(f,key,d,p):return f.call("_sv_lit_"+key,[d,p],"usize")
def read(f,b):return f.op("borrow.read",[b],"readbuf")
def endread(f,b):f.op("loan.end",[b])
def fill(f,s,p,n):f.op("buffer.fill_range",[s,lc(f,p),lc(f,n),f.c(0,"u8")])
def move(f,s,d,p,n):f.op("buffer.move_within",[s,d,p,n])
def put32(f,s,p,v):f.call("_sv_put32",[s,lc(f,p),v])

def layout(f,p):
 access,secret,token,present,region,service,time,host,uri=p
 has=f.eq(present,f.c(1))
 names=f.sel(has,lc(f,len(BASE_NAMES)+len(TOKEN_NAME)),lc(f,len(BASE_NAMES)),"usize")
 tokenextra=plus(f,length(f,token),lc(f,len(LITERALS["token_header"])+1))
 unsigned=plus(f,lc(f,len(LITERALS["headers0"])),length(f,host),
   lc(f,len(LITERALS["hash_header"])+64+len(LITERALS["date_header"])+16+1),
   f.sel(has,tokenextra,lc(f,0),"usize"))
 canonical=plus(f,lc(f,5+2+1+1+64),length(f,uri),unsigned,names)
 scope=plus(f,lc(f,8+1+1+len(b"aws4_request")),length(f,region),length(f,service))
 # Three slashes: day/region/service/aws4_request.
 scope=f.add(scope,lc(f,1),"usize")
 text=plus(f,lc(f,len(LITERALS["algorithm"])+16+1+1+64),scope)
 auth=plus(f,lc(f,len(LITERALS["authorization"])+1+len(LITERALS["signed"])+len(LITERALS["signature"])+64),
   length(f,access),scope,names)
 headers=plus(f,lc(f,len(LITERALS["authorization_header"])+1),auth,unsigned)
 offsets={};pos=lc(f,0)
 for key,n in [("body",lc(f,64)),("canonical",canonical),("scope",scope),("text",text),
               ("signature",lc(f,64)),("authorization",auth),("headers",headers)]:
  offsets[key]=pos;pos=f.add(pos,n,"usize")
 signedoff=plus(f,offsets["canonical"],lc(f,5+2+1),length(f,uri),unsigned)
 return dict(total=pos,names=names,unsigned=unsigned,canonical=canonical,scope=scope,text=text,
             authorization=auth,headers=headers,signedoff=signedoff,offsets=offsets)

def render():
 parts=["hia-asm.v1 hepta.hia.program.v8 pipecat_aws_sigv4\n"]
 for key,value in LITERALS.items():
  f=F("_sv_lit_"+key,["mutbuf","usize"],"usize");d,p=f.p
  for i,b in enumerate(value):f.op("buffer.store",[d,f.add(p,lc(f,i),"usize"),f.c(b,"u8")])
  f.ret(f.add(p,lc(f,len(value)),"usize"));parts.append(f.end())
 f=F("_sv_append",["readbuf","mutbuf","usize"],"usize");s,d,p=f.p;n=length(f,s)
 f.op("buffer.copy_range",[d,s,p,lc(f,0),n]);f.ret(f.add(p,n,"usize"));parts.append(f.end())
 f=F("_sv_put32",["mutbuf","usize","u32"],"");s,p,v=f.p
 for i in range(4):
  b=v if i==0 else f.op("int.shr.checked",[v,f.c(i*8)],"u32")
  f.op("buffer.store",[s,f.add(p,lc(f,i),"usize"),f.cast(b,"u8")])
 f.ret();parts.append(f.end())
 f=F("_sv_hex32",["readbuf","usize","mutbuf","usize"],"usize");s,src,d,dst=f.p
 f.j("loop",s,src,d,dst,lc(f,0))
 s,src,d,dst,i=f.block("loop",["readbuf","usize","mutbuf","usize","usize"])
 f.br(f.cmp("lt",i,lc(f,32)),"byte",[s,src,d,dst,i],"done",[dst])
 s,src,d,dst,i=f.block("byte",["readbuf","usize","mutbuf","usize","usize"])
 b=f.op("buffer.load",[s,f.add(src,i,"usize")],"u8");v=f.cast(b,"u32")
 hi=f.op("int.shr.checked",[v,f.c(4)],"u32");lo=f.op("bit.and",[v,f.c(15)],"u32")
 for delta,x in enumerate([hi,lo]):
  code=f.add(x,f.sel(f.cmp("lt",x,f.c(10)),f.c(48),f.c(87)))
  off=plus(f,dst,f.mul(i,lc(f,2),"usize"),lc(f,delta))
  f.op("buffer.store",[d,off,f.cast(code,"u8")])
 f.j("loop",s,src,d,dst,f.add(i,lc(f,1),"usize"))
 dst,=f.block("done",["usize"]);f.ret(f.add(dst,lc(f,64),"usize"));parts.append(f.end())

 # Range adapters reuse the frozen SHA compressor and its BE length writer.
 for internal in (False,True):
  nm="_sv_finish_internal" if internal else "_sv_finish_range"
  ts=["mutbuf","usize","usize","u64"] if internal else ["readbuf","usize","usize","mutbuf","u64"]
  f=F(nm,ts,"")
  if internal:s,start,n,prefix=f.p;src=None
  else:src,start,n,s,prefix=f.p
  bits=f.mul(f.add(f.cast(n,"u64"),prefix,"u64"),f.c(8,"u64"),"u64")
  looptypes=([] if internal else ["readbuf"])+["mutbuf","usize","usize","u64"]
  state=([] if internal else [src])+[s,start,n,bits]
  f.j("loop",*state)
  b=f.block("loop",looptypes)
  if internal:s,start,n,bits=b;src=None
  else:src,s,start,n,bits=b
  f.br(f.cmp("ge",n,lc(f,64)),"full",b,"tail",b)
  b=f.block("full",looptypes)
  if internal:s,start,n,bits=b;src=None
  else:src,s,start,n,bits=b
  if internal:move(f,s,lc(f,32),start,lc(f,64))
  else:f.op("buffer.copy_range",[s,src,lc(f,32),start,lc(f,64)])
  f.call("_sha256_compress",[s])
  f.j("loop",*(([] if internal else [src])+[s,f.add(start,lc(f,64),"usize"),f.sub(n,lc(f,64),"usize"),bits]))
  b=f.block("tail",looptypes)
  if internal:s,start,n,bits=b;src=None
  else:src,s,start,n,bits=b
  fill(f,s,32,64)
  if internal:move(f,s,lc(f,32),start,n)
  else:f.op("buffer.copy_range",[s,src,lc(f,32),start,n])
  f.op("buffer.store",[s,f.add(lc(f,32),n,"usize"),f.c(128,"u8")])
  f.br(f.cmp("le",n,lc(f,55)),"last",[s,bits],"extra",[s,bits])
  s,bits=f.block("extra",["mutbuf","u64"]);f.call("_sha256_compress",[s]);fill(f,s,32,64);f.j("last",s,bits)
  s,bits=f.block("last",["mutbuf","u64"]);f.call("_sha256_bit_length",[s,bits]);f.call("_sha256_compress",[s]);f.ret();parts.append(f.end())

 # Key source is in scratch at >=192; the compressor uses only [0,192).
 # Data is an external read loan, which can be a range of the output arena.
 f=F("_sv_hmac",["readbuf","usize","usize","mutbuf","usize","usize"],"")
 src,start,n,s,kstart,kn=f.p
 fill(f,s,96,64)
 f.br(f.cmp("gt",kn,lc(f,64)),"long",f.p,"short",f.p)
 src,start,n,s,kstart,kn=f.block("long",["readbuf","usize","usize","mutbuf","usize","usize"])
 f.call("_sha256_init",[s]);f.call("_sv_finish_internal",[s,kstart,kn,f.c(0,"u64")])
 move(f,s,lc(f,96),lc(f,0),lc(f,32));f.j("hash",src,start,n,s)
 src,start,n,s,kstart,kn=f.block("short",["readbuf","usize","usize","mutbuf","usize","usize"])
 move(f,s,lc(f,96),kstart,kn);f.j("hash",src,start,n,s)
 src,start,n,s=f.block("hash",["readbuf","usize","usize","mutbuf"])
 f.call("_sha256_init",[s]);f.call("_sha256_key_pad",[s,f.c(54,"u8")]);f.call("_sha256_compress",[s])
 f.call("_sv_finish_range",[src,start,n,s,f.c(64,"u64")]);move(f,s,lc(f,160),lc(f,0),lc(f,32))
 f.call("_sha256_init",[s]);f.call("_sha256_key_pad",[s,f.c(92,"u8")]);f.call("_sha256_compress",[s])
 fill(f,s,32,64);move(f,s,lc(f,32),lc(f,160),lc(f,32))
 f.op("buffer.store",[s,lc(f,64),f.c(128,"u8")]);f.call("_sha256_bit_length",[s,f.c(768,"u64")]);f.call("_sha256_compress",[s])
 move(f,s,lc(f,192),lc(f,0),lc(f,32));f.ret();parts.append(f.end())

 f=F("_sv_uri",["readbuf"],"u32");s,=f.p
 status=f.call("pc_utf8_validate",[s],"u32")
 f.br(f.AND(f.eq(status,f.c(0)),f.cmp("gt",length(f,s),lc(f,0))),"first",[s],"invalid",[])
 s,=f.block("first",["readbuf"]);b=f.op("buffer.load",[s,lc(f,0)],"u8")
 f.br(f.eq(b,f.c(47,"u8")),"loop",[s,lc(f,0)],"invalid",[])
 s,i=f.block("loop",["readbuf","usize"])
 f.br(f.cmp("lt",i,length(f,s)),"byte",[s,i],"done",[])
 s,i=f.block("byte",["readbuf","usize"]);b=f.op("buffer.load",[s,i],"u8")
 bad=f.OR(*(f.eq(b,f.c(x,"u8")) for x in (13,10,63,35)))
 f.br(bad,"invalid",[],"loop",[s,f.add(i,lc(f,1),"usize")])
 f.block("invalid");f.ret(f.c(INVALID));f.block("done");f.ret(f.c(0));parts.append(f.end())

 f=F("_sv_host",["readbuf"],"u32");s,=f.p
 status=f.call("pc_utf8_validate",[s],"u32");f.br(f.eq(status,f.c(0)),"loop",[s,lc(f,0)],"invalid",[])
 s,i=f.block("loop",["readbuf","usize"]);f.br(f.cmp("lt",i,length(f,s)),"byte",[s,i],"done",[])
 s,i=f.block("byte",["readbuf","usize"]);b=f.op("buffer.load",[s,i],"u8")
 valid=f.OR(f.eq(b,f.c(9,"u8")),f.AND(f.cmp("ge",b,f.c(32,"u8")),f.ne(b,f.c(127,"u8"))))
 f.br(valid,"loop",[s,f.add(i,lc(f,1),"usize")],"invalid",[])
 f.block("invalid");f.ret(f.c(INVALID));f.block("done");f.ret(f.c(0));parts.append(f.end())

 f=F("_sv_post_size",TYPES,"u32");access,secret,token,present,region,service,time,host,uri=f.p
 checks=[
  f.call("pc_aws_credentials_validate",[access,secret,token,present],"u32"),
  f.call("pc_aws_signing_names_validate",[region,service],"u32"),
  f.call("pc_aws_timestamp_validate",[time],"u32"),f.call("_sv_host",[host],"u32"),f.call("_sv_uri",[uri],"u32")]
 ok=f.AND(*(f.eq(x,f.c(0)) for x in checks))
 f.br(ok,"size",f.p,"invalid",[])
 p=f.block("size",TYPES);sz=layout(f,p);f.br(f.cmp("le",sz["total"],lc(f,MAX)),"ok",[sz["total"]],"large",[])
 total,=f.block("ok",["usize"]);f.ret(f.cast(total,"u32"))
 f.block("large");f.ret(f.c(LARGE));f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())

 f=F("_sv_names",["u32","mutbuf","usize"],"usize");present,d,p=f.p;p=lit(f,"names",d,p)
 f.br(f.eq(present,f.c(1)),"token",[d,p],"done",[p])
 d,p=f.block("token",["mutbuf","usize"]);f.ret(lit(f,"token_name",d,p))
 p,=f.block("done",["usize"]);f.ret(p);parts.append(f.end())
 f=F("_sv_unsigned",["readbuf","readbuf","readbuf","u32","mutbuf","usize"],"usize")
 host,time,token,present,d,p=f.p
 p=lit(f,"headers0",d,p);p=append(f,host,d,p);p=lit(f,"hash_header",d,p)
 move(f,d,p,lc(f,0),lc(f,64));p=f.add(p,lc(f,64),"usize")
 p=lit(f,"date_header",d,p);p=append(f,time,d,p);p=lit(f,"lf",d,p)
 f.br(f.eq(present,f.c(1)),"token",[token,d,p],"done",[p])
 token,d,p=f.block("token",["readbuf","mutbuf","usize"])
 p=lit(f,"token_header",d,p);p=append(f,token,d,p);f.ret(lit(f,"lf",d,p))
 p,=f.block("done",["usize"]);f.ret(p);parts.append(f.end())

 f=F("_sv_post",ALLTYPES,"u32")
 p=f.p[:9];body,out,scratch,report=f.p[9:]
 size=f.call("_sv_post_size",p,"u32")
 f.br(f.cmp("lt",size,f.c(0x80000000)),"capacity",f.p+[size],"bad",[size])
 allp=f.block("capacity",ALLTYPES+["u32"]);p=allp[:9];body,out,scratch,report=allp[9:13];size=allp[13]
 ok=f.AND(f.cmp("ge",length(f,out),f.cast(size,"usize")),f.cmp("ge",length(f,scratch),lc(f,SCRATCH)),f.cmp("ge",length(f,report),lc(f,REPORT)))
 f.br(ok,"compute",allp[:13],"small",[])
 allp=f.block("compute",ALLTYPES);p=allp[:9]
 access,secret,token,present,region,service,time,host,uri=p;body,out,scratch,report=allp[9:]
 sz=layout(f,p);off=sz["offsets"]
 f.call("_sha256_init",[scratch]);f.call("_sv_finish_range",[body,lc(f,0),length(f,body),scratch,f.c(0,"u64")])
 r=read(f,scratch);f.call("_sv_hex32",[r,lc(f,0),out,off["body"]],"usize");endread(f,r)
 at=lit(f,"post",out,off["canonical"]);at=append(f,uri,out,at);at=lit(f,"blank",out,at)
 at=f.call("_sv_unsigned",[host,time,token,present,out,at],"usize");at=lit(f,"lf",out,at)
 at=f.call("_sv_names",[present,out,at],"usize");at=lit(f,"lf",out,at);move(f,out,at,lc(f,0),lc(f,64))
 at=off["scope"];f.op("buffer.copy_range",[out,time,at,lc(f,0),lc(f,8)]);at=f.add(at,lc(f,8),"usize")
 at=lit(f,"slash",out,at);at=append(f,region,out,at);at=lit(f,"slash",out,at);at=append(f,service,out,at);lit(f,"request",out,at)
 r=read(f,out);f.call("_sha256_init",[scratch]);f.call("_sv_finish_range",[r,off["canonical"],sz["canonical"],scratch,f.c(0,"u64")]);endread(f,r)
 at=lit(f,"algorithm",out,off["text"]);at=append(f,time,out,at);at=lit(f,"lf",out,at)
 move(f,out,at,off["scope"],sz["scope"]);at=f.add(at,sz["scope"],"usize");at=lit(f,"lf",out,at)
 r=read(f,scratch);f.call("_sv_hex32",[r,lc(f,0),out,at],"usize");endread(f,r)
 # Scope and text are complete before key derivation uses their read ranges.
 at=lit(f,"key_prefix",scratch,lc(f,224));append(f,secret,scratch,at)
 f.call("_sv_hmac",[time,lc(f,0),lc(f,8),scratch,lc(f,224),f.add(lc(f,4),length(f,secret),"usize")])
 for message in (region,service):f.call("_sv_hmac",[message,lc(f,0),length(f,message),scratch,lc(f,192),lc(f,32)])
 r=read(f,out);request=plus(f,off["scope"],f.sub(sz["scope"],lc(f,12),"usize"))
 f.call("_sv_hmac",[r,request,lc(f,12),scratch,lc(f,192),lc(f,32)])
 f.call("_sv_hmac",[r,off["text"],sz["text"],scratch,lc(f,192),lc(f,32)]);endread(f,r)
 r=read(f,scratch);f.call("_sv_hex32",[r,lc(f,192),out,off["signature"]],"usize");endread(f,r)
 at=lit(f,"authorization",out,off["authorization"]);at=append(f,access,out,at);at=lit(f,"slash",out,at)
 move(f,out,at,off["scope"],sz["scope"]);at=f.add(at,sz["scope"],"usize");at=lit(f,"signed",out,at)
 at=f.call("_sv_names",[present,out,at],"usize");at=lit(f,"signature",out,at);move(f,out,at,off["signature"],lc(f,64))
 at=lit(f,"authorization_header",out,off["headers"]);move(f,out,at,off["authorization"],sz["authorization"])
 at=f.add(at,sz["authorization"],"usize");at=lit(f,"lf",out,at);f.call("_sv_unsigned",[host,time,token,present,out,at],"usize")
 put32(f,report,0,f.cast(sz["total"],"u32"))
 put32(f,report,4,f.add(f.c(5),present));put32(f,report,8,f.sel(f.eq(present,f.c(1)),f.c(3),f.c(1)));put32(f,report,12,f.c(0))
 spans=[(off["canonical"],sz["canonical"]),(off["scope"],sz["scope"]),(off["text"],sz["text"]),
  (off["signature"],lc(f,64)),(off["authorization"],sz["authorization"]),(off["headers"],sz["headers"]),
  (sz["signedoff"],sz["names"]),(off["body"],lc(f,64))]
 for i,(start,n) in enumerate(spans):
  put32(f,report,16+8*i,f.cast(start,"u32"));put32(f,report,20+8*i,f.cast(n,"u32"))
 fill(f,scratch,0,SCRATCH);f.ret(f.c(0))
 size,=f.block("bad",["u32"]);f.ret(size)
 f.block("small");f.ret(f.c(SMALL));parts.append(f.end())

 # Six public foreign ranges fit the pinned borrowed-byte ABI's eight-range cap.
 # The fixed descriptor contains eight (offset,length) LE-u32 pairs after flags.
 # Copying each admitted field into an exact-length native owner lets us reuse
 # the separately qualified whole-buffer validators without host construction.
 f=F("_sv_get32",["readbuf","usize"],"u32");s,p=f.p;v=f.c(0)
 for i in range(4):
  b=f.cast(f.op("buffer.load",[s,f.add(p,lc(f,i),"usize")],"u8"),"u32")
  if i:b=f.op("int.shl.checked",[b,f.c(8*i)],"u32")
  v=f.op("bit.or",[v,b],"u32")
 f.ret(v);parts.append(f.end())
 f=F("_sv_fields",["readbuf","readbuf"],"u32");fields,strings=f.p
 f.br(f.eq(length(f,fields),lc(f,72)),"header",[fields,strings],"invalid",[])
 fields,strings=f.block("header",["readbuf","readbuf"])
 flag=f.call("_sv_get32",[fields,lc(f,0)],"u32");reserved=f.call("_sv_get32",[fields,lc(f,4)],"u32")
 checks=[f.cmp("le",flag,f.c(1)),f.eq(reserved,f.c(0))]
 caps=[256,4096,16384,63,63,16,MAX,MAX]
 for i,cap in enumerate(caps):
  off=f.cast(f.call("_sv_get32",[fields,lc(f,8+8*i)],"u32"),"usize")
  n=f.cast(f.call("_sv_get32",[fields,lc(f,12+8*i)],"u32"),"usize")
  checks += [f.cmp("le",off,length(f,strings)),f.cmp("le",n,f.sub(length(f,strings),off,"usize")),f.cmp("le",n,lc(f,cap))]
 f.br(f.AND(*checks),"done",[],"invalid",[])
 f.block("done");f.ret(f.c(0));f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())
 for sizeonly in (True,False):
  types=["readbuf","readbuf"] if sizeonly else ["readbuf","readbuf","readbuf","mutbuf","mutbuf","mutbuf"]
  name="pc_aws_sigv4_post_size" if sizeonly else "pc_aws_sigv4_post"
  f=F(name,types,"u32");f.l[0]=f.l[0].replace("effects(read,write,trap)","effects(alloc,read,write,trap)")
  fields,strings=f.p[:2];status=f.call("_sv_fields",[fields,strings],"u32")
  f.br(f.eq(status,f.c(0)),"allocate",f.p,"invalid",[])
  args=f.block("allocate",types);fields,strings=args[:2];owners=[];success=[]
  for i in range(8):
   n=f.cast(f.call("_sv_get32",[fields,lc(f,12+8*i)],"u32"),"usize")
   owner=f.var();ok=f.var();f.l.append("  "+owner+":buffer,"+ok+":bool = buffer.try_new("+n+")")
   owners.append(owner);success.append(ok)
  f.br(f.AND(*success),"copy",args+owners,"allocation",owners)
  block=f.block("copy",types+["buffer"]*8);args=block[:len(types)];owners=block[len(types):];fields,strings=args[:2]
  for i,owner in enumerate(owners):
   off=f.cast(f.call("_sv_get32",[fields,lc(f,8+8*i)],"u32"),"usize")
   n=f.cast(f.call("_sv_get32",[fields,lc(f,12+8*i)],"u32"),"usize")
   w=f.op("borrow.mut",[owner],"mutbuf")
   f.op("buffer.copy_range",[w,strings,lc(f,0),off,n]);endread(f,w)
  loans=[read(f,o) for o in owners]
  present=f.call("_sv_get32",[fields,lc(f,0)],"u32")
  callargs=loans[:3]+[present]+loans[3:]
  if not sizeonly:callargs+=args[2:]
  result=f.call("_sv_post_size" if sizeonly else "_sv_post",callargs,"u32")
  for r in loans:endread(f,r)
  for owner in owners:
   w=f.op("borrow.mut",[owner],"mutbuf");f.op("buffer.fill",[w,f.c(0,"u8")]);endread(f,w);f.op("owner.drop",[owner])
  f.ret(result)
  owners=f.block("allocation",["buffer"]*8)
  for o in owners:f.op("owner.drop",[o])
  f.ret(f.c(0x80000004))
  f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())

 for name,value in [("pc_aws_sigv4_scratch_bytes",SCRATCH),("pc_aws_sigv4_report_bytes",REPORT)]:
  f=F(name,[],"u32");f.ret(f.c(value));parts.append(f.end())
 return "\n".join(parts)

def abi():
 return dict(schema="pipecat.hia.abi.v1",dependencies=["crypto/sha256","protocol/aws_auth"],
  expected_exports=["_auth_alnum","_auth_graphic","_auth_hex","_auth_region_byte","_auth_unreserved","pc_sha256_scratch_bytes","pc_hmac_sha256_scratch_bytes","pc_aws_sigv4_scratch_bytes","pc_aws_sigv4_report_bytes","pc_aws_sigv4_post_size","pc_aws_sigv4_post"],
  borrowed_exports=[dict(name=n,max_extent=MAX) for n in ("pc_aws_sigv4_post_size","pc_aws_sigv4_post")])

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--check",action="store_true");a=p.parse_args()
 root=Path(__file__).resolve().parent
 files={root/"aws_sigv4.hia":render(),root/"aws_sigv4.abi.json":json.dumps(abi(),indent=2)+"\n"}
 for path,text in files.items():
  if a.check:
   if not path.exists() or path.read_text()!=text:raise SystemExit("generated file differs: "+str(path))
  else:path.write_text(text)
 print("PASS: deterministic AWS SigV4 HIA expansion" if a.check else "wrote AWS SigV4 HIA/ABI")
if __name__=="__main__":main()
