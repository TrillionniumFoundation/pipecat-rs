#!/usr/bin/env python3
"""Deterministically expand native Bedrock prepared-body request construction."""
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
INVALID,SMALL,LARGE,ALLOC=0x80000001,0x80000002,0x80000003,0x80000004
CREDENTIAL,REGION,LIMITS,ENDPOINT,BODY_LIMIT,MODEL,SIGNING,URL_META=range(0x80000010,0x80000018)
REPORT=144
PLAN=256
SCRATCH=4324
FIELDS=160
NAMES=["access","secret","token","region","time","model","value","scheme","host","path","origin"]
TYPES=["readbuf","readbuf","readbuf","mutbuf","mutbuf","u32"]
CTYPES=["readbuf","readbuf","readbuf","mutbuf","mutbuf","mutbuf","mutbuf","mutbuf","mutbuf","mutbuf","mutbuf","u32"]
def z(f,n):return f.c(n,"usize")
def n(f,s):return f.op("buffer.len",[s],"usize")
def load(f,s,p):return f.op("buffer.load",[s,p],"u8")
def r(f,s):return f.op("borrow.read",[s],"readbuf")
def w(f,s):return f.op("borrow.mut",[s],"mutbuf")
def end(f,x):f.op("loan.end",[x])
def get(f,s,p):return f.call("_sv_get32",[s,z(f,p)],"u32")
def put(f,s,p,v):f.call("_sv_put32",[s,z(f,p),v])
def u64(f,s,p):
 lo=f.cast(get(f,s,p),"u64");hi=f.cast(get(f,s,p+4),"u64")
 return f.op("bit.or",[lo,f.op("int.shl.checked",[hi,f.c(32,"u64")],"u64")],"u64")
def off(f,fields,i):return f.cast(get(f,fields,72+8*i),"usize")
def size(f,fields,i):return f.cast(get(f,fields,76+8*i),"usize")
def ps(f,s,p):
 loan=r(f,s);v=f.cast(get(f,loan,224+p),"usize");end(f,loan);return v
def lit(f,out,p,value):
 for i,b in enumerate(value):f.op("buffer.store",[out,f.add(p,z(f,i),"usize"),f.c(b,"u8")])
 return f.add(p,z(f,len(value)),"usize")
def cp(f,out,source,p,start,amount):f.op("buffer.copy_range",[out,source,p,start,amount])
def clear(f,owner):
 loan=w(f,owner);f.op("buffer.fill",[loan,f.c(0,"u8")]);end(f,loan);f.op("owner.drop",[owner])
def allocated(f,sizes):
 owners=[];oks=[]
 for length in sizes:
  o=f.var();ok=f.var();f.l.append("  "+o+":buffer,"+ok+":bool = buffer.try_new("+length+")");owners.append(o);oks.append(ok)
 return owners,f.AND(*oks) if len(oks)>1 else oks[0]
def copy_fields(f,fields,strings,indices,owners):
 for i,o in zip(indices,owners):
  q=w(f,o);cp(f,q,strings,z(f,0),off(f,fields,i),size(f,fields,i));end(f,q)
def alloc_effect(f):f.l[0]=f.l[0].replace("effects(read,write,trap)","effects(alloc,read,write,trap)")
def cleanup_return(f,owners,result):
 for o in owners:clear(f,o)
 f.ret(result)
def add(f,*values):
 v=values[0]
 for q in values[1:]:v=f.add(v,q,"usize")
 return v
def route_lengths(f,model,stream):
 encoded=f.cast(f.call("pc_aws_component_encoded_size",[model,f.c(0)],"u32"),"usize")
 suffix=f.sel(f.eq(stream,f.c(1)),z(f,15),z(f,8),"usize")
 path=add(f,z(f,8),encoded,suffix)
 canon=add(f,z(f,8),f.sub(f.mul(encoded,z(f,2),"usize"),n(f,model),"usize"),suffix)
 return encoded,path,canon
def render():
 parts=["hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_request\n"]
 # Preserve the model subset enforced before the original private route().
 f=F("pc_bedrock_model_validate",["readbuf"],"u32");model,=f.p
 ok=f.AND(f.cmp("gt",n(f,model),z(f,0)),f.cmp("le",n(f,model),z(f,2048)))
 f.br(ok,"loop",[model,z(f,0),f.c(0),f.c(True,"bool")],"bad",[])
 ts=["readbuf","usize","u32","bool"]
 model,i,seg,dots=f.block("loop",ts)
 f.br(f.cmp("lt",i,n(f,model)),"byte",[model,i,seg,dots],"last",[seg,dots])
 model,i,seg,dots=f.block("byte",ts);b=load(f,model,i)
 allowed=f.OR(f.call("_auth_alnum",[b],"bool"),*(f.eq(b,f.c(c,"u8")) for c in (45,46,95,58,47)))
 f.br(allowed,"accepted",[model,i,seg,dots,b],"bad",[])
 model,i,seg,dots,b=f.block("accepted",ts+["u8"])
 f.br(f.eq(b,f.c(47,"u8")),"separator",[model,i,seg,dots],"part",[model,i,seg,dots,b])
 model,i,seg,dots=f.block("separator",ts)
 bad=f.AND(dots,f.OR(f.eq(seg,f.c(1)),f.eq(seg,f.c(2))))
 f.br(bad,"bad",[],"loop",[model,f.add(i,z(f,1),"usize"),f.c(0),f.c(True,"bool")])
 model,i,seg,dots,b=f.block("part",ts+["u8"])
 f.j("loop",model,f.add(i,z(f,1),"usize"),f.add(seg,f.c(1)),f.AND(dots,f.eq(b,f.c(46,"u8"))))
 seg,dots=f.block("last",["u32","bool"]);bad=f.AND(dots,f.OR(f.eq(seg,f.c(1)),f.eq(seg,f.c(2))))
 f.ret(f.sel(bad,f.c(MODEL),f.c(0)));f.block("bad");f.ret(f.c(MODEL));parts.append(f.end())

 f=F("pc_bedrock_route_size",["readbuf","u32"],"u32");model,stream=f.p
 f.br(f.cmp("le",stream,f.c(1)),"model",[model,stream],"invalid",[])
 model,stream=f.block("model",["readbuf","u32"]);status=f.call("pc_bedrock_model_validate",[model],"u32")
 f.br(f.eq(status,f.c(0)),"length",[model,stream],"modelbad",[])
 model,stream=f.block("length",["readbuf","u32"]);e,path,canon=route_lengths(f,model,stream)
 f.ret(f.cast(add(f,path,canon),"u32"))
 f.block("invalid");f.ret(f.c(INVALID));f.block("modelbad");f.ret(f.c(MODEL));parts.append(f.end())

 f=F("pc_bedrock_route",["readbuf","u32","mutbuf","mutbuf"],"u32");alloc_effect(f)
 model,stream,out,report=f.p;status=f.call("pc_bedrock_route_size",[model,stream],"u32")
 f.br(f.cmp("lt",status,f.c(0x80000000)),"capacity",f.p+[status],"bad",[status])
 model,stream,out,report,total=f.block("capacity",["readbuf","u32","mutbuf","mutbuf","u32"])
 ok=f.AND(f.cmp("ge",n(f,out),f.cast(total,"usize")),f.cmp("ge",n(f,report),z(f,16)))
 f.br(ok,"allocate",[model,stream,out,report,total],"small",[])
 model,stream,out,report,total=f.block("allocate",["readbuf","u32","mutbuf","mutbuf","u32"])
 e,path,canon=route_lengths(f,model,stream);double=f.sub(f.mul(e,z(f,2),"usize"),n(f,model),"usize")
 owners,ok=allocated(f,[e,double]);f.br(ok,"compute",[model,stream,out,report,total]+owners,"allocation",owners)
 model,stream,out,report,total,encoded,canonical=f.block("compute",["readbuf","u32","mutbuf","mutbuf","u32","buffer","buffer"])
 ew=w(f,encoded);f.call("pc_aws_component_encode",[model,f.c(0),ew],"u32");end(f,ew)
 er=r(f,encoded);cw=w(f,canonical);f.call("pc_aws_component_encode",[er,f.c(0),cw],"u32");end(f,cw)
 at=lit(f,out,z(f,0),b"/model/");cp(f,out,er,at,z(f,0),n(f,er));at=add(f,at,n(f,er))
 at=lit(f,out,at,b"/");end(f,er)
 f.br(f.eq(stream,f.c(1)),"stream_path",[out,report,total,encoded,canonical,at],"plain_path",[out,report,total,encoded,canonical,at])
 for block,suffix in [("stream_path",b"converse-stream"),("plain_path",b"converse")]:
  out,report,total,encoded,canonical,at=f.block(block,["mutbuf","mutbuf","u32","buffer","buffer","usize"])
  at=lit(f,out,at,suffix);pathlen=at;at=lit(f,out,at,b"/model/")
  cr=r(f,canonical);cp(f,out,cr,at,z(f,0),n(f,cr));at=add(f,at,n(f,cr));end(f,cr);at=lit(f,out,at,b"/");at=lit(f,out,at,suffix)
  put(f,report,0,f.c(0));put(f,report,4,f.cast(pathlen,"u32"));put(f,report,8,f.cast(pathlen,"u32"));put(f,report,12,f.cast(f.sub(at,pathlen,"usize"),"u32"))
  cleanup_return(f,[encoded,canonical],total)
 owners=f.block("allocation",["buffer"]*2);cleanup_return(f,owners,f.c(ALLOC))
 status,=f.block("bad",["u32"]);f.ret(status);f.block("small");f.ret(f.c(SMALL));parts.append(f.end())

 # Constructor credentials precede config admission in the original public flow.
 f=F("_br_credentials",["readbuf","readbuf"],"u32");alloc_effect(f);fields,strings=f.p
 owners,ok=allocated(f,[size(f,fields,i) for i in range(3)])
 f.br(ok,"copy",f.p+owners,"allocation",owners)
 fields,strings,*owners=f.block("copy",["readbuf","readbuf"]+["buffer"]*3);copy_fields(f,fields,strings,[0,1,2],owners)
 loans=[r(f,o) for o in owners];status=f.call("pc_aws_credentials_validate",loans+[get(f,fields,0)],"u32")
 for q in loans:end(f,q)
 result=f.sel(f.eq(status,f.c(0)),f.c(0),f.c(CREDENTIAL));cleanup_return(f,owners,result)
 owners=f.block("allocation",["buffer"]*3);cleanup_return(f,owners,f.c(ALLOC));parts.append(f.end())

 # Config::url orders region, complete numeric limits/retry, then endpoint.
 f=F("_br_config",["readbuf","readbuf"],"u32");alloc_effect(f);fields,strings=f.p;indices=[3,6,7,8,9]
 owners,ok=allocated(f,[size(f,fields,i) for i in indices])
 f.br(ok,"copy",f.p+owners,"allocation",owners)
 fields,strings,*owners=f.block("copy",["readbuf","readbuf"]+["buffer"]*5);copy_fields(f,fields,strings,indices,owners)
 reg=r(f,owners[0]);status=f.call("pc_aws_region_validate",[reg],"u32");end(f,reg)
 f.br(f.eq(status,f.c(0)),"limits",[fields]+owners,"region",owners)
 fields,*owners=f.block("limits",["readbuf"]+["buffer"]*5)
 request,event,response,output,queue=[u64(f,fields,p) for p in (32,40,48,56,64)]
 flag=get(f,fields,20);retry=get(f,fields,24)
 checks=[f.cmp("gt",request,f.c(0,"u64")),f.cmp("le",request,f.c(64<<20,"u64")),
 f.cmp("ge",event,f.c(16,"u64")),f.cmp("le",event,f.c(16<<20,"u64")),
 f.cmp("gt",response,f.c(0,"u64")),f.cmp("le",response,f.c(256<<20,"u64")),
 f.cmp("gt",output,f.c(0,"u64")),f.cmp("le",output,f.c(8<<20,"u64")),
 f.cmp("gt",queue,f.c(0,"u64")),f.cmp("le",queue,f.c(1024,"u64")),
 f.eq(f.op("bit.and",[flag,f.c(7)],"u32"),f.c(7)),
 f.OR(f.eq(retry,f.c(0)),f.ne(f.op("bit.and",[flag,f.c(8)],"u32"),f.c(0)))]
 f.br(f.AND(*checks),"product",[fields,output,queue]+owners,"limitsbad",owners)
 fields,output,queue,*owners=f.block("product",["readbuf","u64","u64"]+["buffer"]*5)
 # Individual bounds prove this product cannot overflow; equivalent to the
 # original saturating_mul test on the admitted domain.
 product=f.mul(output,queue,"u64");f.br(f.cmp("le",product,f.c(256<<20,"u64")),"endpoint",[fields]+owners,"limitsbad",owners)
 fields,*owners=f.block("endpoint",["readbuf"]+["buffer"]*5);loans=[r(f,o) for o in owners]
 reg,value,scheme,host,path=loans
 status=f.call("pc_aws_provider_endpoint_admit",[value,reg,scheme,host,path,get(f,fields,8),f.c(3)],"u32")
 for q in loans:end(f,q)
 cleanup_return(f,owners,f.sel(f.eq(status,f.c(0)),f.c(0),f.c(ENDPOINT)))
 for block,code in [("allocation",ALLOC),("region",REGION),("limitsbad",LIMITS)]:
  owners=f.block(block,["buffer"]*5);cleanup_return(f,owners,f.c(code))
 parts.append(f.end())

 # This stage consumes an already-admitted provider JSON body and resolved
 # model. It rechecks byte limits/model syntax and the supplied URL representation.
 f=F("_br_plan",["readbuf","readbuf","readbuf","mutbuf"],"u32");alloc_effect(f)
 fields,strings,body,meta=f.p
 too_big=f.cmp("gt",f.cast(n(f,body),"u64"),u64(f,fields,32))
 f.br(too_big,"bodybad",[],"allocate",f.p)
 args=f.block("allocate",["readbuf","readbuf","readbuf","mutbuf"]);fields,strings,body,meta=args
 indices=[5,8,10,4];owners,ok=allocated(f,[size(f,fields,i) for i in indices])
 f.br(ok,"copy",args+owners,"allocation",owners)
 fields,strings,body,meta,*owners=f.block("copy",["readbuf","readbuf","readbuf","mutbuf"]+["buffer"]*4)
 copy_fields(f,fields,strings,indices,owners)
 model=r(f,owners[0]);status=f.call("pc_bedrock_model_validate",[model],"u32");end(f,model)
 f.br(f.eq(status,f.c(0)),"origin",[fields,meta]+owners,"modelbad",owners)
 fields,meta,*owners=f.block("origin",["readbuf","mutbuf"]+["buffer"]*4)
 origin=r(f,owners[2]);valid=f.AND(f.eq(f.call("pc_utf8_validate",[origin],"u32"),f.c(0)),f.cmp("gt",n(f,origin),z(f,0)));end(f,origin)
 f.br(valid,"originlast",[fields,meta]+owners,"urlbad",owners)
 fields,meta,*owners=f.block("originlast",["readbuf","mutbuf"]+["buffer"]*4)
 origin=r(f,owners[2]);last=load(f,origin,f.sub(n(f,origin),z(f,1),"usize"));end(f,origin)
 f.br(f.eq(last,f.c(47,"u8")),"time",[fields,meta]+owners,"urlbad",owners)
 fields,meta,*owners=f.block("time",["readbuf","mutbuf"]+["buffer"]*4)
 time=r(f,owners[3]);status=f.call("pc_aws_timestamp_validate",[time],"u32");end(f,time)
 f.br(f.eq(status,f.c(0)),"sizes",[fields,meta]+owners,"signbad",owners)
 fields,meta,*owners=f.block("sizes",["readbuf","mutbuf"]+["buffer"]*4)
 model,host,origin=[r(f,x) for x in owners[:3]]
 e,path,canon=route_lengths(f,model,get(f,fields,4))
 hp=f.op("int.shr.checked",[get(f,fields,8),f.c(4)],"u32")
 hs=f.call("pc_aws_host_size",[host,hp,get(f,fields,12),get(f,fields,16)],"u32")
 prefix=f.sub(n(f,origin),z(f,1),"usize")
 packed=add(f,*(size(f,fields,i) for i in [0,1,2,3,4]),z(f,7),f.cast(hs,"usize"),canon)
 for q in (model,host,origin):end(f,q)
 ok=f.AND(f.cmp("lt",hs,f.c(0x80000000)),f.cmp("le",packed,z(f,MAX)))
 f.br(ok,"store",[meta,path,canon,f.cast(hs,"usize"),prefix,packed]+owners,"large",owners)
 meta,path,canon,host,prefix,packed,*owners=f.block("store",["mutbuf"]+["usize"]*5+["buffer"]*4)
 vals=[path,canon,add(f,path,canon),host,prefix,add(f,prefix,path),packed,z(f,0)]
 for i,v in enumerate(vals):put(f,meta,224+4*i,f.cast(v,"u32"))
 cleanup_return(f,owners,f.c(0))
 for block,code in [("allocation",ALLOC),("modelbad",MODEL),("urlbad",URL_META),("signbad",SIGNING),("large",LARGE)]:
  owners=f.block(block,["buffer"]*4);cleanup_return(f,owners,f.c(code))
 f.block("bodybad");f.ret(f.c(BODY_LIMIT));parts.append(f.end())

 # Shared construction stage. All mutations before commit target native-owned
 # buffers. The only writes to caller output/report occur after every failure
 # point, including signer allocation and signing, has completed.
 f=F("_br_construct",CTYPES,"u32");alloc_effect(f)
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=f.p
 owners,ok=allocated(f,[size(f,fields,5),size(f,fields,8)])
 f.br(ok,"copy",f.p+owners,"allocation",owners)
 a=f.block("copy",CTYPES+["buffer"]*2);args=a[:12];owners=a[12:]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 copy_fields(f,fields,strings,[5,8],owners)
 model=r(f,owners[0]);status=f.call("pc_bedrock_route",[model,get(f,fields,4),route,meta],"u32");end(f,model)
 f.br(f.cmp("lt",status,f.c(0x80000000)),"host",args+owners,"derivedbad",owners+[status])
 a=f.block("host",CTYPES+["buffer"]*2);args=a[:12];owners=a[12:]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 h=r(f,owners[1]);hp=f.op("int.shr.checked",[get(f,fields,8),f.c(4)],"u32")
 status=f.call("pc_aws_host",[h,hp,get(f,fields,12),get(f,fields,16),host],"u32");end(f,h)
 f.br(f.cmp("lt",status,f.c(0x80000000)),"pack",args+owners,"derivedbad",owners+[status])
 a=f.block("pack",CTYPES+["buffer"]*2);args=a[:12];owners=a[12:]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 for o in owners:clear(f,o)
 put(f,sfields,0,get(f,fields,0));put(f,sfields,4,f.c(0))
 pos=z(f,0)
 for target,source in enumerate([0,1,2,3,"service",4,"host","canonical"]):
  start=pos
  if isinstance(source,int):
   amount=size(f,fields,source);cp(f,sstrings,strings,pos,off(f,fields,source),amount);pos=add(f,pos,amount)
  elif source=="service":pos=lit(f,sstrings,pos,b"bedrock")
  elif source=="host":
   loan=r(f,host);cp(f,sstrings,loan,pos,z(f,0),n(f,loan));pos=add(f,pos,n(f,loan));end(f,loan)
  else:
   loan=r(f,route);amount=ps(f,meta,4);cp(f,sstrings,loan,pos,ps(f,meta,0),amount);pos=add(f,pos,amount);end(f,loan)
  put(f,sfields,8+8*target,f.cast(start,"u32"));put(f,sfields,12+8*target,f.cast(f.sub(pos,start,"usize"),"u32"))
 sf,ss=r(f,sfields),r(f,sstrings);amount=f.call("pc_aws_sigv4_post_size",[sf,ss],"u32");end(f,sf);end(f,ss)
 mapped=f.sel(f.eq(amount,f.c(INVALID)),f.c(SIGNING),amount)
 f.br(f.cmp("lt",amount,f.c(0x80000000)),"post_allocate",args+[amount],"bad",[mapped])
 a=f.block("post_allocate",CTYPES+["u32"]);args=a[:12];amount=a[12]
 owners,ok=allocated(f,[f.cast(amount,"usize")])
 f.br(ok,"sign",args+owners,"postallocation",owners)
 a=f.block("sign",CTYPES+["buffer"]);args=a[:12];post=a[12]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 sf,ss,po=r(f,sfields),r(f,sstrings),w(f,post)
 status=f.call("pc_aws_sigv4_post",[sf,ss,body,po,scratch,meta],"u32")
 for q in (sf,ss,po):end(f,q)
 mapped=f.sel(f.eq(status,f.c(INVALID)),f.c(SIGNING),status)
 f.br(f.eq(status,f.c(0)),"total",args+[post],"postbad",[post,mapped])
 a=f.block("total",CTYPES+["buffer"]);args=a[:12];post=a[12]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 mr=r(f,meta);postsize=f.cast(get(f,mr,0),"usize");headers=f.cast(get(f,mr,60),"usize");end(f,mr)
 accept=f.sel(f.eq(get(f,fields,4),f.c(1)),z(f,len(b"application/vnd.amazon.eventstream")),z(f,len(b"application/json")),"usize")
 total=add(f,ps(f,meta,8),ps(f,meta,20),ps(f,meta,12),accept,postsize,z(f,8),accept,headers)
 f.br(f.cmp("le",total,z(f,MAX)),"mode",args+[post,total],"postbad",[post,f.c(LARGE)])
 a=f.block("mode",CTYPES+["buffer","usize"]);args=a[:12];post,total=a[12:]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 f.br(f.eq(measure,f.c(1)),"measured",[post,total],"capacity",args+[post,total])
 post,total=f.block("measured",["buffer","usize"]);cleanup_return(f,[post],f.cast(total,"u32"))
 a=f.block("capacity",CTYPES+["buffer","usize"]);args=a[:12];post,total=a[12:]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 ok=f.AND(f.cmp("ge",n(f,out),total),f.cmp("ge",n(f,report),z(f,REPORT)))
 f.br(ok,"commit",args+[post],"postbad",[post,f.c(SMALL)])
 a=f.block("commit",CTYPES+["buffer"]);args=a[:12];post=a[12]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 rr=r(f,route);cp(f,out,rr,z(f,0),z(f,0),ps(f,meta,8));urlpos=ps(f,meta,8)
 cp(f,out,strings,urlpos,off(f,fields,10),ps(f,meta,16))
 cp(f,out,rr,add(f,urlpos,ps(f,meta,16)),z(f,0),ps(f,meta,0));end(f,rr)
 hostpos=add(f,urlpos,ps(f,meta,20));hr=r(f,host);cp(f,out,hr,hostpos,z(f,0),n(f,hr));end(f,hr)
 f.br(f.eq(get(f,fields,4),f.c(1)),"stream_accept",args+[post],"plain_accept",args+[post])
 for block,value in [("stream_accept",b"application/vnd.amazon.eventstream"),("plain_accept",b"application/json")]:
  a=f.block(block,CTYPES+["buffer"]);args=a[:12];post=a[12]
  fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
  at=add(f,ps(f,meta,8),ps(f,meta,20),ps(f,meta,12));lit(f,out,at,value);f.j("finish",*(args+[post]))
 a=f.block("finish",CTYPES+["buffer"]);args=a[:12];post=a[12]
 fields,strings,body,route,host,meta,sfields,sstrings,scratch,out,report,measure=args
 pathlen,canonlen,routeall,hostlen,urlprefix,urllen=[ps(f,meta,p) for p in (0,4,8,12,16,20)]
 acceptlen=f.sel(f.eq(get(f,fields,4),f.c(1)),z(f,len(b"application/vnd.amazon.eventstream")),z(f,len(b"application/json")),"usize")
 urlpos=routeall;hostpos=add(f,urlpos,urllen);acceptpos=add(f,hostpos,hostlen);postpos=add(f,acceptpos,acceptlen)
 pr=r(f,post);postlen=n(f,pr);cp(f,out,pr,postpos,z(f,0),postlen)
 mr=r(f,meta);oldheaderspos=f.cast(get(f,mr,56),"usize");oldheaderslen=f.cast(get(f,mr,60),"usize")
 headerspos=add(f,postpos,postlen);at=lit(f,out,headerspos,b"accept:")
 f.op("buffer.move_within",[out,at,acceptpos,acceptlen]);at=add(f,at,acceptlen);at=lit(f,out,at,b"\n")
 cp(f,out,pr,at,oldheaderspos,oldheaderslen);total=add(f,at,oldheaderslen);end(f,pr)
 for offset,value in [(0,f.cast(total,"u32")),(4,f.c(1)),(8,f.add(get(f,mr,4),f.c(1))),(12,get(f,mr,8)),
                      (16,f.cast(n(f,body),"u32")),(20,get(f,fields,4)),(24,f.c(0)),(28,f.c(0))]:put(f,report,offset,value)
 spans=[(z(f,0),pathlen),(pathlen,canonlen),(urlpos,urllen),(hostpos,hostlen),(acceptpos,acceptlen),
        (headerspos,f.sub(total,headerspos,"usize")),(postpos,postlen)]
 for src in (16,24,32,40,48,64,72):
  spans.append((add(f,postpos,f.cast(get(f,mr,src),"usize")),f.cast(get(f,mr,src+4),"usize")))
 for i,(start,length) in enumerate(spans):
  put(f,report,32+8*i,f.cast(start,"u32"));put(f,report,36+8*i,f.cast(length,"u32"))
 end(f,mr);cleanup_return(f,[post],f.cast(total,"u32"))
 owners=f.block("allocation",["buffer"]*2);cleanup_return(f,owners,f.c(ALLOC))
 owners=f.block("postallocation",["buffer"]);cleanup_return(f,owners,f.c(ALLOC))
 *owners,status=f.block("derivedbad",["buffer","buffer","u32"]);cleanup_return(f,owners,status)
 post,status=f.block("postbad",["buffer","u32"]);cleanup_return(f,[post],status)
 status,=f.block("bad",["u32"]);f.ret(status);parts.append(f.end())

 f=F("pc_bedrock_request",TYPES,"u32");alloc_effect(f)
 fields,strings,body,out,report,measure=f.p
 f.br(f.eq(n(f,fields),z(f,FIELDS)),"descriptor",f.p,"invalid",[])
 args=f.block("descriptor",TYPES);fields,strings,body,out,report,measure=args
 checks=[f.cmp("le",get(f,fields,0),f.c(1)),f.cmp("le",get(f,fields,4),f.c(1)),
  f.cmp("le",get(f,fields,8),f.c(31)),f.cmp("le",get(f,fields,12),f.c(65535)),
  f.cmp("le",get(f,fields,16),f.c(1)),f.cmp("le",get(f,fields,20),f.c(15)),
  f.cmp("le",get(f,fields,24),f.c(1)),f.eq(get(f,fields,28),f.c(0)),
  f.cmp("le",measure,f.c(1)),f.OR(f.eq(get(f,fields,16),f.c(1)),f.eq(get(f,fields,12),f.c(0)))]
 for i in range(11):
  start,amount=off(f,fields,i),size(f,fields,i)
  checks.extend([f.cmp("le",start,n(f,strings)),f.cmp("le",amount,f.sub(n(f,strings),start,"usize"))])
 f.br(f.AND(*checks),"credentials",args,"invalid",[])
 args=f.block("credentials",TYPES);fields,strings,body,out,report,measure=args
 status=f.call("_br_credentials",[fields,strings],"u32")
 f.br(f.eq(status,f.c(0)),"config",args,"bad",[status])
 args=f.block("config",TYPES);fields,strings,body,out,report,measure=args
 status=f.call("_br_config",[fields,strings],"u32")
 f.br(f.eq(status,f.c(0)),"meta",args,"bad",[status])
 args=f.block("meta",TYPES);owners,ok=allocated(f,[z(f,PLAN)])
 f.br(ok,"plan",args+owners,"firstallocation",owners)
 a=f.block("plan",TYPES+["buffer"]);args=a[:6];metaowner=a[6]
 fields,strings,body,out,report,measure=args
 mw=w(f,metaowner);status=f.call("_br_plan",[fields,strings,body,mw],"u32");end(f,mw)
 f.br(f.eq(status,f.c(0)),"allocate",args+[metaowner],"planbad",[metaowner,status])
 a=f.block("allocate",TYPES+["buffer"]);args=a[:6];metaowner=a[6]
 mr=r(f,metaowner);routebytes=f.cast(get(f,mr,232),"usize");hostbytes=f.cast(get(f,mr,236),"usize");packedbytes=f.cast(get(f,mr,248),"usize");end(f,mr)
 owners,ok=allocated(f,[routebytes,hostbytes,z(f,72),packedbytes,z(f,SCRATCH)])
 f.br(ok,"construct",args+[metaowner]+owners,"allocation",[metaowner]+owners)
 a=f.block("construct",TYPES+["buffer"]*6);args=a[:6];owners=a[6:]
 fields,strings,body,out,report,measure=args
 metaowner,routeowner,hostowner,fieldsowner,stringsowner,scratchowner=owners
 loans=[w(f,o) for o in [routeowner,hostowner,metaowner,fieldsowner,stringsowner,scratchowner]]
 status=f.call("_br_construct",[fields,strings,body]+loans+[out,report,measure],"u32")
 for q in loans:end(f,q)
 cleanup_return(f,owners,status)
 owners=f.block("allocation",["buffer"]*6);cleanup_return(f,owners,f.c(ALLOC))
 owner,=f.block("firstallocation",["buffer"]);cleanup_return(f,[owner],f.c(ALLOC))
 owner,status=f.block("planbad",["buffer","u32"]);cleanup_return(f,[owner],status)
 status,=f.block("bad",["u32"]);f.ret(status)
 f.block("invalid");f.ret(f.c(INVALID));parts.append(f.end())
 return "\n".join(parts)
def abi():
 names=["pc_bedrock_model_validate","pc_bedrock_route_size","pc_bedrock_route","pc_bedrock_request"]
 return dict(schema="pipecat.hia.abi.v1",dependencies=["protocol/aws_endpoint","protocol/aws_sigv4"],
  expected_exports=["_auth_alnum","_auth_graphic","_auth_hex","_auth_region_byte","_auth_unreserved","_ae_port_digits",
   "pc_sha256_scratch_bytes","pc_hmac_sha256_scratch_bytes","pc_aws_sigv4_scratch_bytes","pc_aws_sigv4_report_bytes"]+names,
  borrowed_exports=[dict(name=name,max_extent=MAX) for name in names])
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--check",action="store_true");a=p.parse_args()
 root=Path(__file__).resolve().parent
 files={root/"bedrock_request.hia":render(),root/"bedrock_request.abi.json":json.dumps(abi(),indent=2)+"\n"}
 for path,text in files.items():
  if a.check:
   if not path.exists() or path.read_text()!=text:raise SystemExit("generated file differs: "+str(path))
  else:path.write_text(text)
 print("PASS: deterministic Bedrock request HIA expansion" if a.check else "wrote native Bedrock request HIA/ABI")
if __name__=="__main__":main()
