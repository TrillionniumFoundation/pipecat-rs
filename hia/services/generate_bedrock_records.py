#!/usr/bin/env python3
"""Expand a native received-chunk/prelude/record driver composed with ConverseDecoder."""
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
ACC=96
DECODER=33024
PROGRESS=32
MAGIC=0x31524342
BAD_STATE,BUSY,TERMINAL,CANCELLED,SMALL,ALLOC=range(0x80000601,0x80000607)
RESPONSE_LIMIT,PRELUDE,TRUNCATED=0x80000610,0x80000611,0x80000612
DS_SMALL,DS_ALLOC,DS_BAD=0x80000102,0x80000103,0x80000101
RT=["mutbuf","mutbuf","readbuf","mutbuf","mutbuf","mutbuf","mutbuf","mutbuf"]
def NF(name,types,ret="u32"):
 f=F(name,types,ret);f.l[0]=f.l[0].replace("effects(read,write,trap)","effects(alloc,read,write,trap)");return f
def z(f,x):return f.c(x,"usize")
def u(f,x):return f.c(x,"u64")
def n(f,s):return f.op("buffer.len",[s],"usize")
def b(f,s,i):return f.op("buffer.load",[s,i],"u8")
def plus(f,*xs,t="usize"):
 x=xs[0]
 for y in xs[1:]:x=f.add(x,y,t)
 return x
def r(f,x):return f.op("borrow.read",[x],"readbuf")
def w(f,x):return f.op("borrow.mut",[x],"mutbuf")
def end(f,x):f.op("loan.end",[x])
def ru(f,s,p,width=4):return f.call("_aws_le",[s,p,z(f,width)],"u64")
def mu(f,s,p,width=4):return f.call("_aws_mut_le",[s,p,z(f,width)],"u64")
def rd(f,s,p,width=4):return ru(f,s,z(f,p),width)
def md(f,s,p,width=4):return mu(f,s,z(f,p),width)
def m32(f,s,p):return f.cast(md(f,s,p),"u32")
def put(f,s,p,v,width=4):f.call("_aws_store_le",[s,p,f.cast(v,"u64"),z(f,width)],"u32")
def putc(f,s,p,v,width=4):put(f,s,z(f,p),v,width)
def copy(f,d,s,at,start,length):f.op("buffer.copy_range",[d,s,at,start,length])
def fill(f,d,at,length):f.op("buffer.fill_range",[d,at,length,f.c(0,"u8")])
def clear(f,o):
 q=w(f,o);f.op("buffer.fill",[q,f.c(0,"u8")]);end(f,q);f.op("owner.drop",[o])
def cleanret(f,owners,result):
 for o in owners:clear(f,o)
 f.ret(result)
def alloc(f,lengths):
 owners=[];oks=[]
 for x in lengths:
  o,ok=f.var(),f.var();f.l.append("  "+o+":buffer,"+ok+":bool = buffer.try_new("+x+")");owners.append(o);oks.append(ok)
 return owners,f.AND(*oks) if len(oks)>1 else oks[0]
def terminal(f,state):
 return f.sel(f.eq(m32(f,state,8),f.c(4)),f.c(CANCELLED),f.c(TERMINAL))
def mapped(f,status):
 return f.sel(f.eq(status,f.c(DS_SMALL)),f.c(SMALL),f.sel(f.eq(status,f.c(DS_ALLOC)),f.c(ALLOC),f.sel(f.eq(status,f.c(DS_BAD)),f.c(BAD_STATE),status)))
def fail_state(f,state,code):
 putc(f,state,8,f.c(3));putc(f,state,80,code)
def decoder_admission(f,acc,decoder,pool):
 status=f.call("_bs_state",[decoder,n(f,pool)],"u32")
 # The decoder buffer extent is checked by _bs_state before these config loads.
 return status
def multi(f,name,args,types):
 result=[f.var() for _ in types]
 f.l.append("  "+",".join(v+":"+t for v,t in zip(result,types))+" = call("+",".join(args)+") "+json.dumps({"function":name},separators=(",",":")))
 return result
def render():
 parts=["hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_records\n"]
 f=NF("_bt_state",["mutbuf","usize"])
 acc,capacity=f.p
 f.br(f.cmp("ge",n(f,acc),z(f,ACC)),"header",[acc,capacity],"bad",[])
 acc,capacity=f.block("header",["mutbuf","usize"])
 mode=m32(f,acc,8);target=f.cast(md(f,acc,12),"usize");used=f.cast(md(f,acc,16),"usize")
 length=f.cast(md(f,acc,20),"usize");cursor=f.cast(md(f,acc,24),"usize");total=md(f,acc,32,8)
 good=f.AND(f.eq(md(f,acc,0),u(f,MAGIC)),f.eq(md(f,acc,4),u(f,1)),f.cmp("le",mode,f.c(4)),
  f.OR(f.eq(target,z(f,12)),f.AND(f.cmp("ge",target,z(f,16)),f.cmp("le",target,z(f,MAX)))),
  f.cmp("lt",used,target),f.cmp("le",used,capacity),f.OR(f.eq(target,z(f,12)),f.cmp("ge",used,z(f,12))),
  f.cmp("le",length,z(f,MAX)),f.cmp("le",cursor,length),f.cmp("le",f.cast(length,"u64"),total),f.cmp("le",total,md(f,acc,40,8)),
  f.OR(f.ne(mode,f.c(0)),f.eq(cursor,length)),f.OR(f.ne(mode,f.c(1)),f.cmp("lt",cursor,length)))
 f.ret(f.sel(good,f.c(0),f.c(BAD_STATE)));f.block("bad");f.ret(f.c(BAD_STATE));parts.append(f.end())

 f=NF("_bt_report",["mutbuf","mutbuf","u32","u32"])
 acc,out,events,ready=f.p
 for offset,source in [(0,24),(4,20),(8,16),(12,12)]:putc(f,out,offset,md(f,acc,source))
 putc(f,out,16,events);putc(f,out,20,ready);putc(f,out,24,md(f,acc,32,8),8);f.ret(f.c(0));parts.append(f.end())

 f=NF("_bt_stage",["mutbuf","mutbuf","readbuf","usize"])
 acc,frame,chunk,capacity=f.p
 target=f.cast(md(f,acc,12),"usize");used=f.cast(md(f,acc,16),"usize");cursor=f.cast(md(f,acc,24),"usize");length=n(f,chunk)
 f.br(f.cmp("ge",capacity,target),"copy",[acc,frame,chunk,target,used,cursor,length],"small",[])
 acc,frame,chunk,target,used,cursor,length=f.block("copy",["mutbuf","mutbuf","readbuf","usize","usize","usize","usize"])
 want=f.sub(target,used,"usize");left=f.sub(length,cursor,"usize");take=f.sel(f.cmp("lt",want,left),want,left,"usize")
 copy(f,frame,chunk,used,cursor,take);used=plus(f,used,take);cursor=plus(f,cursor,take)
 putc(f,acc,16,used);putc(f,acc,24,cursor);putc(f,acc,8,f.sel(f.eq(cursor,length),f.c(0),f.c(1)))
 f.ret(f.sel(f.eq(used,target),f.sel(f.eq(target,z(f,12)),f.c(3),f.c(1)),f.c(0)))
 f.block("small");f.ret(f.c(SMALL));parts.append(f.end())

 f=NF("pc_bedrock_records_init",["mutbuf","mutbuf","mutbuf","u64","u64","u64"])
 acc,decoder,pool,maxevent,maxoutput,maxresponse=f.p
 f.br(f.cmp("ge",n(f,acc),z(f,ACC)),"decoder",f.p,"small",[])
 acc,decoder,pool,maxevent,maxoutput,maxresponse=f.block("decoder",["mutbuf","mutbuf","mutbuf","u64","u64","u64"])
 status=f.call("pc_bedrock_stream_init",[decoder,pool,maxevent,maxoutput],"u32")
 f.br(f.eq(status,f.c(0)),"state",[acc,maxevent,maxoutput,maxresponse],"return",[status])
 acc,maxevent,maxoutput,maxresponse=f.block("state",["mutbuf","u64","u64","u64"])
 fill(f,acc,z(f,0),z(f,ACC));putc(f,acc,0,f.c(MAGIC));putc(f,acc,4,f.c(1));putc(f,acc,12,f.c(12))
 putc(f,acc,40,maxresponse,8);putc(f,acc,48,maxevent,8);putc(f,acc,56,maxoutput,8);f.ret(f.c(0))
 status,=f.block("return",["u32"]);f.ret(mapped(f,status));f.block("small");f.ret(f.c(SMALL));parts.append(f.end())

 f=NF("pc_bedrock_records_begin",["mutbuf","readbuf"])
 acc,chunk=f.p;status=f.call("_bt_state",[acc,z(f,MAX)],"u32")
 f.br(f.eq(status,f.c(0)),"mode",[acc,chunk],"return",[status])
 acc,chunk=f.block("mode",["mutbuf","readbuf"]);mode=m32(f,acc,8)
 f.br(f.cmp("ge",mode,f.c(2)),"terminal",[acc],"idle",[acc,chunk,mode])
 acc,chunk,mode=f.block("idle",["mutbuf","readbuf","u32"])
 f.br(f.eq(mode,f.c(0)),"limit",[acc,chunk],"busy",[])
 acc,chunk=f.block("limit",["mutbuf","readbuf"])
 total=md(f,acc,32,8);length=f.cast(n(f,chunk),"u64");remaining=f.sub(md(f,acc,40,8),total,"u64")
 f.br(f.cmp("le",length,remaining),"accept",[acc,length,total],"too_large",[acc])
 acc,length,total=f.block("accept",["mutbuf","u64","u64"])
 putc(f,acc,20,length);putc(f,acc,24,f.c(0));putc(f,acc,32,f.add(total,length,"u64"),8)
 putc(f,acc,8,f.sel(f.eq(length,u(f,0)),f.c(0),f.c(1)));f.ret(f.c(0))
 acc,=f.block("too_large",["mutbuf"]);fail_state(f,acc,f.c(RESPONSE_LIMIT));f.ret(f.c(RESPONSE_LIMIT))
 acc,=f.block("terminal",["mutbuf"]);f.ret(terminal(f,acc));f.block("busy");f.ret(f.c(BUSY))
 status,=f.block("return",["u32"]);f.ret(status);parts.append(f.end())

 f=NF("pc_bedrock_records_feed",RT)
 acc,frame,chunk,decoder,pool,outmeta,outdata,progress=f.p;args=f.p
 status=f.call("_bt_state",[acc,n(f,frame)],"u32")
 f.br(f.eq(status,f.c(0)),"mode",args,"return",[status])
 args=f.block("mode",RT);acc=args[0]
 f.br(f.cmp("ge",m32(f,acc,8),f.c(2)),"terminal",[acc],"chunk",args)
 args=f.block("chunk",RT);acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 f.br(f.eq(md(f,acc,20),f.cast(n(f,chunk),"u64")),"report",args,"bad",[])
 args=f.block("report",RT);progress=args[-1]
 f.br(f.cmp("ge",n(f,progress),z(f,PROGRESS)),"decoder",args,"small",[])
 args=f.block("decoder",RT);acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 status=f.call("_bs_state",[decoder,n(f,pool)],"u32")
 f.br(f.eq(status,f.c(0)),"binding",args,"bad",[])
 args=f.block("binding",RT);acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 good=f.AND(f.eq(md(f,acc,48,8),md(f,decoder,16,8)),f.eq(md(f,acc,56,8),md(f,decoder,24,8)))
 f.br(good,"active",args,"bad",[])
 args=f.block("active",RT);acc=args[0]
 f.br(f.eq(m32(f,acc,8),f.c(0)),"drained",[acc,args[-1]],"allocate",args)
 acc,progress=f.block("drained",["mutbuf","mutbuf"])
 f.call("_bt_report",[acc,progress,f.c(0),f.c(0)],"u32");f.ret(f.c(0))
 args=f.block("allocate",RT);acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 used=f.cast(md(f,acc,16),"usize");cursor=f.cast(md(f,acc,24),"usize")
 needed=plus(f,used,f.sub(n(f,chunk),cursor,"usize"));stagecap=f.sel(f.cmp("lt",needed,n(f,frame)),needed,n(f,frame),"usize")
 owners,ok=alloc(f,[z(f,ACC),stagecap])
 f.br(ok,"clone",args+owners,"allocation",owners)
 values=f.block("clone",RT+["buffer","buffer"]);args=values[:8];ao,fo=values[8:];acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 aq=w(f,ao);fq=w(f,fo);f.call("_bs_clone",[acc,aq,z(f,ACC)],"u32")
 f.call("_bs_clone",[frame,fq,f.cast(md(f,acc,16),"usize")],"u32");end(f,aq);end(f,fq)
 f.j("stage",*args,ao,fo)
 values=f.block("stage",RT+["buffer","buffer"]);args=values[:8];ao,fo=values[8:];acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 aq=w(f,ao);fq=w(f,fo);status=f.call("_bt_stage",[aq,fq,chunk,n(f,frame)],"u32");end(f,aq);end(f,fq)
 f.br(f.eq(status,f.c(3)),"prelude",args+[ao,fo],"staged",args+[ao,fo,status])
 values=f.block("prelude",RT+["buffer","buffer"]);args=values[:8];ao,fo=values[8:];acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 fq=r(f,fo);status,target,headers=multi(f,"_aws_prelude",[fq],["u32","usize","usize"]);end(f,fq)
 good=f.AND(f.eq(status,f.c(0)),f.cmp("le",f.cast(target,"u64"),md(f,acc,48,8)))
 f.br(good,"frame_capacity",args+[ao,fo,target],"failure",[acc,ao,fo,f.c(PRELUDE)])
 values=f.block("frame_capacity",RT+["buffer","buffer","usize"]);args=values[:8];ao,fo,target=values[8:];acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 f.br(f.cmp("ge",n(f,frame),target),"target",args+[ao,fo,target],"failure",[acc,ao,fo,f.c(SMALL)])
 values=f.block("target",RT+["buffer","buffer","usize"]);args=values[:8];ao,fo,target=values[8:]
 aq=w(f,ao);putc(f,aq,12,target);end(f,aq);f.j("stage",*args,ao,fo)

 values=f.block("staged",RT+["buffer","buffer","u32"]);args=values[:8];ao,fo,status=values[8:];acc=args[0]
 f.br(f.eq(status,f.c(0)),"commit_more",args+[ao,fo],"record_check",args+[ao,fo,status])
 values=f.block("record_check",RT+["buffer","buffer","u32"]);args=values[:8];ao,fo,status=values[8:]
 f.br(f.eq(status,f.c(1)),"record_allocate",args+[ao,fo],"failure",[args[0],ao,fo,status])
 values=f.block("record_allocate",RT+["buffer","buffer"]);args=values[:8];ao,fo=values[8:]
 aq=r(f,ao);length=f.cast(rd(f,aq,12),"usize");end(f,aq);owners,ok=alloc(f,[length]);record=owners[0]
 f.br(ok,"record_copy",args+[ao,fo,record,length],"record_allocation",[ao,fo,record])
 values=f.block("record_copy",RT+["buffer","buffer","buffer","usize"]);args=values[:8];ao,fo,record,length=values[8:]
 fq=r(f,fo);rq=w(f,record);copy(f,rq,fq,z(f,0),z(f,0),length);end(f,fq);end(f,rq)
 acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 rq=r(f,record);status=f.call("pc_bedrock_stream_event",[decoder,pool,rq,outmeta,outdata],"u32");end(f,rq);clear(f,record)
 status=mapped(f,status)
 f.br(f.cmp("lt",status,f.c(0x80000000)),"record_done",args+[ao,fo,status],"failure",[acc,ao,fo,status])
 values=f.block("record_done",RT+["buffer","buffer","u32"]);args=values[:8];ao,fo,events=values[8:];acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 aq=w(f,ao);putc(f,aq,12,f.c(12));putc(f,aq,16,f.c(0))
 putc(f,aq,64,f.add(md(f,aq,64,8),u(f,1),"u64"),8)
 putc(f,aq,72,f.add(md(f,aq,72,8),f.cast(events,"u64"),"u64"),8);end(f,aq)
 oldused=f.cast(md(f,acc,16),"usize")
 aq=r(f,ao);copy(f,acc,aq,z(f,0),z(f,0),z(f,ACC));end(f,aq)
 fill(f,frame,z(f,0),oldused);f.call("_bt_report",[acc,progress,events,f.c(1)],"u32");cleanret(f,[ao,fo],f.c(1))
 values=f.block("commit_more",RT+["buffer","buffer"]);args=values[:8];ao,fo=values[8:];acc,frame,chunk,decoder,pool,outmeta,outdata,progress=args
 aq=r(f,ao);used=f.cast(rd(f,aq,16),"usize");copy(f,acc,aq,z(f,0),z(f,0),z(f,ACC));end(f,aq)
 fq=r(f,fo);copy(f,frame,fq,z(f,0),z(f,0),used);end(f,fq)
 f.call("_bt_report",[acc,progress,f.c(0),f.c(0)],"u32");cleanret(f,[ao,fo],f.c(0))
 acc,ao,fo,status=f.block("failure",["mutbuf","buffer","buffer","u32"])
 resource=f.OR(f.eq(status,f.c(SMALL)),f.eq(status,f.c(ALLOC)),f.eq(status,f.c(BAD_STATE)))
 f.br(resource,"cleanup",[ao,fo,status],"poison",[acc,ao,fo,status])
 acc,ao,fo,status=f.block("poison",["mutbuf","buffer","buffer","u32"]);fail_state(f,acc,status);f.j("cleanup",ao,fo,status)
 ao,fo,status=f.block("cleanup",["buffer","buffer","u32"]);cleanret(f,[ao,fo],status)
 owners=f.block("allocation",["buffer","buffer"]);cleanret(f,owners,f.c(ALLOC))
 owners=f.block("record_allocation",["buffer","buffer","buffer"]);cleanret(f,owners,f.c(ALLOC))
 acc,=f.block("terminal",["mutbuf"]);f.ret(terminal(f,acc))
 f.block("bad");f.ret(f.c(BAD_STATE));f.block("small");f.ret(f.c(SMALL))
 status,=f.block("return",["u32"]);f.ret(status);parts.append(f.end())

 types=["mutbuf"]*7
 f=NF("pc_bedrock_records_finish",types)
 acc,frame,decoder,pool,outmeta,outdata,progress=f.p;args=f.p
 status=f.call("_bt_state",[acc,n(f,frame)],"u32")
 f.br(f.eq(status,f.c(0)),"mode",args,"return",[status])
 args=f.block("mode",types);acc=args[0]
 f.br(f.cmp("ge",m32(f,acc,8),f.c(2)),"terminal",[acc],"idle",args)
 args=f.block("idle",types);acc=args[0]
 f.br(f.eq(m32(f,acc,8),f.c(0)),"report",args,"busy",[])
 args=f.block("report",types);progress=args[-1]
 f.br(f.cmp("ge",n(f,progress),z(f,PROGRESS)),"decoder",args,"small",[])
 args=f.block("decoder",types);acc,frame,decoder,pool,outmeta,outdata,progress=args
 status=f.call("_bs_state",[decoder,n(f,pool)],"u32")
 f.br(f.eq(status,f.c(0)),"binding",args,"bad",[])
 args=f.block("binding",types);acc,frame,decoder,pool,outmeta,outdata,progress=args
 good=f.AND(f.eq(md(f,acc,48,8),md(f,decoder,16,8)),f.eq(md(f,acc,56,8),md(f,decoder,24,8)))
 f.br(good,"partial",args,"bad",[])
 args=f.block("partial",types);acc=args[0]
 f.br(f.eq(md(f,acc,16),u(f,0)),"finish",args,"truncated",[acc])
 args=f.block("finish",types);acc,frame,decoder,pool,outmeta,outdata,progress=args
 status=f.call("pc_bedrock_stream_finish",[decoder,pool,outmeta,outdata],"u32");status=mapped(f,status)
 f.br(f.cmp("lt",status,f.c(0x80000000)),"complete",[acc,progress],"error",[acc,status])
 acc,progress=f.block("complete",["mutbuf","mutbuf"])
 putc(f,acc,8,f.c(2));putc(f,acc,72,f.add(md(f,acc,72,8),u(f,1),"u64"),8)
 f.call("_bt_report",[acc,progress,f.c(1),f.c(0)],"u32");f.ret(f.c(2))
 acc,status=f.block("error",["mutbuf","u32"])
 resource=f.OR(f.eq(status,f.c(SMALL)),f.eq(status,f.c(ALLOC)),f.eq(status,f.c(BAD_STATE)))
 f.br(resource,"return",[status],"poison",[acc,status])
 acc,status=f.block("poison",["mutbuf","u32"]);fail_state(f,acc,status);f.ret(status)
 acc,=f.block("truncated",["mutbuf"]);fail_state(f,acc,f.c(TRUNCATED));f.ret(f.c(TRUNCATED))
 acc,=f.block("terminal",["mutbuf"]);f.ret(terminal(f,acc))
 f.block("busy");f.ret(f.c(BUSY));f.block("small");f.ret(f.c(SMALL));f.block("bad");f.ret(f.c(BAD_STATE))
 status,=f.block("return",["u32"]);f.ret(status);parts.append(f.end())

 f=NF("pc_bedrock_records_cancel",["mutbuf","mutbuf","mutbuf","mutbuf"])
 acc,frame,decoder,pool=f.p;args=f.p
 status=f.call("_bt_state",[acc,n(f,frame)],"u32")
 f.br(f.eq(status,f.c(0)),"decoder",args,"return",[status])
 args=f.block("decoder",["mutbuf"]*4);acc,frame,decoder,pool=args
 status=f.call("_bs_state",[decoder,n(f,pool)],"u32")
 f.br(f.eq(status,f.c(0)),"binding",args,"bad",[])
 args=f.block("binding",["mutbuf"]*4);acc,frame,decoder,pool=args
 good=f.AND(f.eq(md(f,acc,48,8),md(f,decoder,16,8)),f.eq(md(f,acc,56,8),md(f,decoder,24,8)))
 f.br(good,"mode",args,"bad",[])
 args=f.block("mode",["mutbuf"]*4);acc,frame,decoder,pool=args
 f.br(f.eq(m32(f,acc,8),f.c(2)),"done",[],"cancel",args)
 acc,frame,decoder,pool=f.block("cancel",["mutbuf"]*4)
 fill(f,frame,z(f,0),f.cast(md(f,acc,16),"usize"));fill(f,pool,z(f,0),f.cast(md(f,decoder,32),"usize"))
 fill(f,decoder,z(f,128),z(f,DECODER-128));putc(f,decoder,8,f.c(8));putc(f,decoder,12,f.c(0));putc(f,decoder,32,f.c(0));putc(f,decoder,36,f.c(0))
 putc(f,acc,8,f.c(4));putc(f,acc,12,f.c(12));putc(f,acc,16,f.c(0));putc(f,acc,80,f.c(CANCELLED));f.ret(f.c(0))
 f.block("done");f.ret(f.c(0));f.block("bad");f.ret(f.c(BAD_STATE));status,=f.block("return",["u32"]);f.ret(status);parts.append(f.end())
 return "\n".join(parts)
def abi():
 return dict(schema="pipecat.hia.abi.v1",dependencies=["services/bedrock_stream"],
  borrowed_exports=[dict(name="pc_bedrock_records_"+name,max_extent=MAX) for name in ("init","begin","feed","finish","cancel")])
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument("--check",action="store_true");a=p.parse_args();root=Path(__file__).resolve().parent
 files={root/"bedrock_records.hia":render(),root/"bedrock_records.abi.json":json.dumps(abi(),indent=2)+"\n"}
 for path,text in files.items():
  if a.check:
   if not path.exists() or path.read_text()!=text:raise SystemExit("generated file differs: "+str(path))
  else:path.write_text(text)
 print("PASS: deterministic native Bedrock record driver" if a.check else "wrote native Bedrock record driver HIA/ABI")
if __name__=="__main__":main()
