#!/usr/bin/env python3
"""Generate native resolved-settings Bedrock provider body construction."""
from pathlib import Path
import argparse,json,sys
HERE=Path(__file__).resolve().parent
sys.path.insert(0,str(HERE.parent/'protocol'))
from generate_json_number_format import F as BaseF,clear
MAX=1<<20
NONE=0xffffffff
BAD,SMALL,ALLOC,LIMIT,PROFILE=range(0x80001001,0x80001006)
MIME,S3,BASE64,MEDIA_SIZE,IMAGE_INLINE,IMAGE_INVALID,FOREIGN,CONTENT,TOOL_TEXT,MEDIA_ROLE,SYSTEM_TEXT,NO_MESSAGES,FORCED_TOOL=range(0x80001010,0x8000101d)
class F(BaseF):
 def __init__(self,*a,**kw):self.constants={};super().__init__(*a,**kw)
 def block(self,*a,**kw):self.constants={};return super().block(*a,**kw)
 def c(self,n,t='u64'):
  key=(t,n)
  if key not in self.constants:self.constants[key]=super().c(n,t)
  return self.constants[key]
WORDS=['','(empty)','.','additionalModelRequestFields','inferenceConfig','messages','outputConfig','performanceConfig','system','toolConfig','content','role','user','assistant','text','maxTokens','stopSequences','temperature','topP','effort','low','medium','high','xhigh','max','latency','standard','optimized','reasoningContent','reasoningText','signature','redactedContent','image','document','video','format','name','source','bytes','s3Location','uri','toolUse','input','toolUseId','toolResult','json','toolSpec','description','inputSchema','toolChoice','tools','auto','any','tool','cachePoint','type','default','no_operation','Internal placeholder function. Do not call this function.','properties','required','object','png','jpeg','gif','webp','flv','mkv','mov','mpeg','mpg','mp4','three_gp','webm','wmv','pdf','csv','doc','docx','xls','xlsx','html','txt','md']
STATIC=bytearray();LIT={}
for word in WORDS:
 if word in LIT:continue
 raw=word.encode();LIT[word]=len(STATIC)|(len(raw)<<32);STATIC.extend(raw)
FORMATS=[('image/png',1,'png'),('image/jpeg',1,'jpeg'),('image/gif',1,'gif'),('image/webp',1,'webp'),('video/x-flv',3,'flv'),('video/x-matroska',3,'mkv'),('video/quicktime',3,'mov'),('video/mpeg',3,'mpeg'),('video/mp4',3,'mp4'),('video/3gpp',3,'three_gp'),('video/webm',3,'webm'),('video/x-ms-wmv',3,'wmv'),('application/pdf',2,'pdf'),('text/csv',2,'csv'),('application/msword',2,'doc'),('application/vnd.openxmlformats-officedocument.wordprocessingml.document',2,'docx'),('application/vnd.ms-excel',2,'xls'),('application/vnd.openxmlformats-officedocument.spreadsheetml.sheet',2,'xlsx'),('text/html',2,'html'),('text/plain',2,'txt'),('text/markdown',2,'md')]
def eq(f,a,b):return f.cmp('eq',a,b)
def both(f,*a):
 x=a[0]
 for y in a[1:]:x=f.both(x,y)
 return x
def either(f,*a):
 x=a[0]
 for y in a[1:]:x=f.either(x,y)
 return x
def length(f,b):return f.cast(f.op('buffer.len',[b],'usize'),'u64')
def rd(f,b,at,width=4):return f.call('_jf_load_r',[b,at,f.c(width)])
def wr(f,b,at,v,width=4):return f.call('_jf_store',[b,at,v,f.c(width)])
def state(f,s,at):return f.call('_jf_load_m',[s,f.c(at),f.c(8)])
def put(f,s,at,v):return wr(f,s,f.c(at),v,8)
def vrd(f,n,i,at,width=4):return rd(f,n,f.add(f.mul(i,f.c(48)),f.c(at)),width)
def packed(f,off,count):return f.bor(off,f.shl(count,f.c(32)))
def off(f,span):return f.band(span,f.c(NONE))
def size(f,span):return f.shr(span,f.c(32))
def span(f,b,at):return rd(f,b,at,8)
def rebase(f,sp,base):return f.sel(eq(f,size(f,sp),f.c(0)),f.c(0),f.add(sp,base))
def literal(f,word):return f.c(LIT[word])
def msgrow(f,d,i):return f.add(f.c(64),f.mul(i,f.c(64)))
def partrow(f,d,i):return f.add(f.add(f.c(64),f.mul(rd(f,d,f.c(4)),f.c(64))),f.mul(i,f.c(48)))
def callrow(f,d,i):return f.add(f.add(f.add(f.c(64),f.mul(rd(f,d,f.c(4)),f.c(64))),f.mul(rd(f,d,f.c(8)),f.c(48))),f.mul(i,f.c(32)))
def toolrow(f,d,i):return f.add(callrow(f,d,rd(f,d,f.c(12))),f.mul(i,f.c(32)))
def loan(f,b,mutable=False):return f.op('borrow.mut' if mutable else 'borrow.read',[b],'mutbuf' if mutable else 'readbuf')
def end(f,*ls):
 for x in ls:f.op('loan.end',[x])
def alloc(f,n):
 owner,ok=f.var(),f.var();f.lines.append('  '+owner+':buffer,'+ok+':bool = buffer.try_new('+f.cast(n,'usize')+')');return owner,ok
def cleanup(f,owners,result):
 for x in owners:clear(f,x)
 f.ret(result)
def node(f,s,n,parent,key,tag,data=None,bits=None):return f.call('_bb_new',[s,n,parent,literal(f,key) if key in LIT else key,f.c(tag),f.c(0) if data is None else data,f.c(0) if bits is None else bits])
def close(f,s,n,i):return f.call('_bb_end',[s,n,i])
def string(f,s,n,parent,key,sp):return node(f,s,n,parent,key,5,sp)
def append(f,s,p,src,at,count):return f.call('_bb_pool',[s,p,src,at,count])
def textnode(f,s,n,parent,sp):return f.call('_bb_text',[s,n,parent,sp])
def contextspan(f,d,at,s):return rebase(f,span(f,d,at),state(f,s,24))
def good(f,status):return f.cmp('lt',status,f.c(0x80000000))
def render():
 out=['hia-asm.v1 hepta.hia.program.v8 pipecat_bedrock_body\n']
 for emit in [emit_arena,emit_admission,emit_formats,emit_media,emit_parts,emit_tool_result,emit_messages,emit_system,emit_tools,emit_body,emit_public]:emit(out)
 return '\n'.join(out)

def emit_arena(out):
 f=F('_bb_new',['mutbuf','mutbuf']+['u64']*5);s,n,parent,key,tag,data,bits=f.p;i=state(f,s,0);put(f,s,0,f.add(i,f.c(1)))
 f.br(eq(f,state(f,s,16),f.c(1)),'write',f.p+[i],'done',[i])
 s,n,parent,key,tag,data,bits,i=f.block('write',['mutbuf','mutbuf']+['u64']*6);at=f.mul(i,f.c(48))
 for pos,value,width in [(0,tag,4),(4,parent,4),(8,f.add(i,f.c(1)),4),(16,data,8),(24,key,8),(32,bits,8)]:wr(f,n,f.add(at,f.c(pos)),value,width)
 f.br(eq(f,parent,f.c(NONE)),'done',[i],'parent',[n,parent,i])
 n,parent,i=f.block('parent',['mutbuf','u64','u64']);at=f.add(f.mul(parent,f.c(48)),f.c(12));count=f.call('_jf_load_m',[n,at,f.c(4)]);wr(f,n,at,f.add(count,f.c(1)));f.j('done',i)
 i,=f.block('done',['u64']);f.ret(i);out.append(f.end())
 f=F('_bb_end',['mutbuf','mutbuf','u64']);s,n,i=f.p;f.br(eq(f,state(f,s,16),f.c(1)),'write',f.p,'done',[])
 s,n,i=f.block('write',['mutbuf','mutbuf','u64']);wr(f,n,f.add(f.mul(i,f.c(48)),f.c(8)),state(f,s,0));f.j('done')
 f.block('done');f.ret(f.c(0));out.append(f.end())
 f=F('_bb_pool',['mutbuf','mutbuf','readbuf','u64','u64']);s,p,src,start,count=f.p;at=state(f,s,8);put(f,s,8,f.add(at,count))
 f.br(eq(f,state(f,s,16),f.c(1)),'copy',[p,src,start,count,at,f.c(0)],'done',[at,count]);t=['mutbuf','readbuf']+['u64']*4
 a=f.block('copy',t);p,src,start,count,at,i=a;f.br(f.cmp('lt',i,count),'byte',a,'done',[at,count])
 p,src,start,count,at,i=f.block('byte',t);b=f.op('buffer.load',[src,f.cast(f.add(start,i),'usize')],'u8');f.op('buffer.store',[p,f.cast(f.add(at,i),'usize'),b]);f.j('copy',p,src,start,count,at,f.add(i,f.c(1)))
 at,count=f.block('done',['u64','u64']);f.ret(f.sel(eq(f,count,f.c(0)),f.c(0),packed(f,at,count)));out.append(f.end())
 f=F('_bb_prefix',['readbuf','readbuf']);a,b=f.p;stop=f.sel(f.cmp('lt',length(f,a),length(f,b)),length(f,a),length(f,b));f.j('loop',a,b,stop,f.c(0))
 a,b,stop,i=f.block('loop',['readbuf','readbuf','u64','u64']);f.br(f.cmp('lt',i,stop),'byte',[a,b,stop,i],'yes',[])
 a,b,stop,i=f.block('byte',['readbuf','readbuf','u64','u64']);x=f.op('buffer.load',[a,f.cast(i,'usize')],'u8');y=f.op('buffer.load',[b,f.cast(i,'usize')],'u8');f.br(eq(f,x,y),'loop',[a,b,stop,f.add(i,f.c(1))],'no',[])
 f.block('yes');f.ret(f.c(1));f.block('no');f.ret(f.c(0));out.append(f.end())
 f=F('_bb_init',['readbuf','readbuf','mutbuf','mutbuf','u64']);cp,vp,s,p,streaming=f.p;shared=f.call('_bb_prefix',[cp,vp]);base=f.c(len(STATIC));vpbase=f.sel(eq(f,shared,f.c(1)),base,f.add(base,length(f,cp)))
 total=f.sel(eq(f,shared,f.c(1)),f.add(base,f.sel(f.cmp('gt',length(f,cp),length(f,vp)),length(f,cp),length(f,vp))),f.add(vpbase,length(f,vp)))
 for pos,value in [(0,f.c(0)),(8,base),(24,base),(32,vpbase),(40,f.c(0)),(48,streaming),(56,f.c(0)),(64,f.c(0)),(72,f.c(0))]:put(f,s,pos,value)
 f.br(eq(f,state(f,s,16),f.c(1)),'literals',[cp,vp,s,p,total,vpbase],'inputs',[cp,vp,s,p,total,vpbase])
 cp,vp,s,p,total,vpbase=f.block('literals',['readbuf','readbuf','mutbuf','mutbuf','u64','u64'])
 for at in range(0,len(STATIC),8):wr(f,p,f.c(at),f.c(int.from_bytes(STATIC[at:at+8],'little')),len(STATIC[at:at+8]))
 f.j('inputs',cp,vp,s,p,total,vpbase)
 cp,vp,s,p,total,vpbase=f.block('inputs',['readbuf','readbuf','mutbuf','mutbuf','u64','u64']);append(f,s,p,cp,f.c(0),length(f,cp));put(f,s,8,vpbase);append(f,s,p,vp,f.c(0),length(f,vp));put(f,s,8,total);f.ret(f.c(0));out.append(f.end())
 f=F('_bb_import',['mutbuf','mutbuf','readbuf']+['u64']*4);s,n,src,root,parent,key,base=f.p;count=f.sub(vrd(f,src,root,8),root);first=state(f,s,0);put(f,s,0,f.add(first,count))
 f.br(eq(f,state(f,s,16),f.c(1)),'start',f.p+[first,count],'done',[])
 s,n,src,root,parent,key,base,first,count=f.block('start',['mutbuf','mutbuf','readbuf']+['u64']*6)
 at=f.add(f.mul(parent,f.c(48)),f.c(12));wr(f,n,at,f.add(f.call('_jf_load_m',[n,at,f.c(4)]),f.c(1)));f.j('loop',n,src,root,parent,key,base,first,count,f.c(0));t=['mutbuf','readbuf']+['u64']*7
 a=f.block('loop',t);n,src,root,parent,key,base,first,count,i=a;f.br(f.cmp('lt',i,count),'row',a,'done',[])
 n,src,root,parent,key,base,first,count,i=f.block('row',t);si=f.add(root,i);dst=f.mul(f.add(first,i),f.c(48));delta=f.sub(first,root)
 sp=packed(f,vrd(f,src,si,16),vrd(f,src,si,20));kp=packed(f,vrd(f,src,si,24),vrd(f,src,si,28))
 for pos,value,width in [(0,vrd(f,src,si,0),4),(4,f.sel(eq(f,i,f.c(0)),parent,f.add(vrd(f,src,si,4),delta)),4),(8,f.add(vrd(f,src,si,8),delta),4),(12,vrd(f,src,si,12),4),(16,rebase(f,sp,base),8),(24,f.sel(eq(f,i,f.c(0)),key,rebase(f,kp,base)),8),(32,vrd(f,src,si,32,8),8)]:wr(f,n,f.add(dst,f.c(pos)),value,width)
 f.j('loop',n,src,root,parent,key,base,first,count,f.add(i,f.c(1)))
 f.block('done');f.ret(f.c(0));out.append(f.end())
 f=F('_bb_text',['mutbuf','mutbuf','u64','u64']);s,n,parent,sp=f.p;o=node(f,s,n,parent,'',7);string(f,s,n,o,'text',f.sel(eq(f,size(f,sp),f.c(0)),literal(f,'(empty)'),sp));close(f,s,n,o);f.ret(f.c(0));out.append(f.end())
 f=F('_bb_cache',['mutbuf','mutbuf','u64']);s,n,parent=f.p;o=node(f,s,n,parent,'',7);q=node(f,s,n,o,'cachePoint',7);string(f,s,n,q,'type',literal(f,'default'));close(f,s,n,q);close(f,s,n,o);f.ret(f.c(0));out.append(f.end())

def emit_admission(out):
 f=F('_bb_admit',['readbuf']*5+['u64']);d,cp,v,vp,r,stream=f.p;status=f.cast(f.call('pc_context_validate',[d,cp,v,vp],'u32'),'u64')
 f.br(eq(f,status,f.c(0)),'resolved',f.p,'return',[status])
 a=f.block('resolved',['readbuf']*5+['u64']);d,cp,v,vp,r,stream=a
 f.br(both(f,eq(f,length(f,r),f.c(64)),f.cmp('le',stream,f.c(1))),'header',[v,vp,r],'bad',[])
 v,vp,r=f.block('header',['readbuf']*3);flags=rd(f,r,f.c(4));model=span(f,r,f.c(8));system=span(f,r,f.c(16))
 modelok=f.call('_ctx_string',[vp,off(f,model),size(f,model)]);systemok=f.call('_ctx_string',[vp,off(f,system),size(f,system)])
 valid=both(f,eq(f,rd(f,r,f.c(0)),f.c(1)),f.cmp('le',flags,f.c(127)),eq(f,modelok,f.c(0)),eq(f,systemok,f.c(0)),f.cmp('le',rd(f,r,f.c(56)),f.c(2)),f.cmp('le',rd(f,r,f.c(60)),f.c(5)))
 valid=both(f,valid,either(f,f.cmp('ne',f.band(flags,f.c(1)),f.c(0)),eq(f,system,f.c(0))))
 maxv=rd(f,r,f.c(24),8);valid=both(f,valid,f.sel(f.cmp('ne',f.band(flags,f.c(2)),f.c(0)),both(f,f.cmp('gt',maxv,f.c(0)),f.cmp('le',maxv,f.c(NONE))),eq(f,maxv,f.c(0)),'bool'))
 for bit,at in [(4,32),(8,40)]:
  raw=rd(f,r,f.c(at),8);mag=f.band(raw,f.c((1<<63)-1));sample=both(f,f.cmp('le',mag,f.c(0x3ff0000000000000)),either(f,eq(f,f.shr(raw,f.c(63)),f.c(0)),eq(f,mag,f.c(0))))
  valid=both(f,valid,f.sel(f.cmp('ne',f.band(flags,f.c(bit)),f.c(0)),sample,eq(f,raw,f.c(0)),'bool'))
 f.br(valid,'additional',[v,r,flags],'bad',[])
 v,r,flags=f.block('additional',['readbuf','readbuf','u64']);i=rd(f,r,f.c(52));f.br(eq(f,i,f.c(NONE)),'stops',[v,r,flags],'additional_range',[v,r,flags,i])
 v,r,flags,i=f.block('additional_range',['readbuf','readbuf','u64','u64']);f.br(f.cmp('lt',i,f.div(length(f,v),f.c(48))),'additional_kind',[v,r,flags,i],'bad',[])
 v,r,flags,i=f.block('additional_kind',['readbuf','readbuf','u64','u64']);f.br(eq(f,vrd(f,v,i,0),f.c(7)),'stops',[v,r,flags],'bad',[])
 v,r,flags=f.block('stops',['readbuf','readbuf','u64']);i=rd(f,r,f.c(48));f.br(eq(f,f.band(flags,f.c(64)),f.c(0)),'nostops',[i],'stop_range',[v,i])
 i,=f.block('nostops',['u64']);f.br(eq(f,i,f.c(NONE)),'ok',[],'bad',[])
 v,i=f.block('stop_range',['readbuf','u64']);f.br(f.cmp('lt',i,f.div(length(f,v),f.c(48))),'stop_kind',[v,i],'bad',[])
 v,i=f.block('stop_kind',['readbuf','u64']);f.br(eq(f,vrd(f,v,i,0),f.c(6)),'stop_loop',[v,f.add(i,f.c(1)),vrd(f,v,i,8)],'bad',[])
 v,i,stop=f.block('stop_loop',['readbuf','u64','u64']);f.br(f.cmp('lt',i,stop),'stop_element',[v,i,stop],'ok',[])
 v,i,stop=f.block('stop_element',['readbuf','u64','u64']);f.br(eq(f,vrd(f,v,i,0),f.c(5)),'stop_loop',[v,vrd(f,v,i,8),stop],'bad',[])
 f.block('ok');f.ret(f.c(0));f.block('bad');f.ret(f.c(BAD));status,=f.block('return',['u64']);f.ret(status);out.append(f.end())

def bytes_equal(f,b,at,raw):
 result=f.c(True,'bool')
 for i in range(0,len(raw),8):result=both(f,result,eq(f,rd(f,b,f.add(at,f.c(i)),len(raw[i:i+8])),f.c(int.from_bytes(raw[i:i+8],'little'))))
 return result
def emit_formats(out):
 f=F('_bb_format',['readbuf','u64','u64','u64']);f.j('name0',*f.p)
 for j,(mime,kind,fmt) in enumerate(FORMATS):
  cp,sp,filename,present=f.block('name'+str(j),['readbuf']+['u64']*3);a=[cp,sp,filename,present];nextname='name'+str(j+1)
  f.br(eq(f,size(f,sp),f.c(len(mime))),'bytes'+str(j),a,nextname,a)
  cp,sp,filename,present=f.block('bytes'+str(j),['readbuf']+['u64']*3);a=[cp,sp,filename,present];f.br(bytes_equal(f,cp,off(f,sp),mime.encode()),'found'+str(j),[cp,filename,present],nextname,a)
  cp,filename,present=f.block('found'+str(j),['readbuf','u64','u64'])
  if mime=='video/mpeg':
   f.br(both(f,eq(f,present,f.c(1)),f.cmp('ge',size(f,filename),f.c(4))),'extension',[cp,filename],'mpeg',[])
   cp,filename=f.block('extension',['readbuf','u64']);at=f.sub(f.add(off(f,filename),size(f,filename)),f.c(4));value=rd(f,cp,at,4);fold=f.bor(value,f.c(0x20202000));f.ret(f.sel(eq(f,fold,f.c(int.from_bytes(b'.mpg','little'))),f.c(22),f.c(j+1)))
   f.block('mpeg');f.ret(f.c(j+1))
  else:f.ret(f.c(j+1))
 f.block('name'+str(len(FORMATS)),['readbuf']+['u64']*3);f.ret(f.c(MIME));out.append(f.end())
 f=F('_bb_char',['mutbuf','mutbuf','u64']);s,p,b=f.p;at=state(f,s,8);put(f,s,8,f.add(at,f.c(1)));f.br(eq(f,state(f,s,16),f.c(1)),'write',[p,b,at],'done',[])
 p,b,at=f.block('write',['mutbuf','u64','u64']);f.op('buffer.store',[p,f.cast(at,'usize'),f.cast(b,'u8')]);f.j('done');f.block('done');f.ret(f.c(0));out.append(f.end())
 f=F('_bb_docname',['readbuf','mutbuf','mutbuf','u64','u64']);cp,s,p,sp,present=f.p;f.br(eq(f,present,f.c(1)),'start',[cp,s,p,sp],'default',[])
 cp,s,p,sp=f.block('start',['readbuf','mutbuf','mutbuf','u64']);f.j('loop',cp,s,p,off(f,sp),f.add(off(f,sp),size(f,sp)),state(f,s,8),f.c(0));t=['readbuf','mutbuf','mutbuf']+['u64']*4
 a=f.block('loop',t);cp,s,p,i,stop,start,pending=a;f.br(f.cmp('lt',i,stop),'byte',a,'finish',[s,start])
 cp,s,p,i,stop,start,pending=f.block('byte',t);b=f.cast(f.op('buffer.load',[cp,f.cast(i,'usize')],'u8'),'u64')
 allowed=either(f,both(f,f.cmp('ge',b,f.c(48)),f.cmp('le',b,f.c(57))),both(f,f.cmp('ge',b,f.c(65)),f.cmp('le',b,f.c(90))),both(f,f.cmp('ge',b,f.c(97)),f.cmp('le',b,f.c(122))),*[eq(f,b,f.c(x)) for x in b'-()[]'])
 f.br(allowed,'allowed',[cp,s,p,i,stop,start,pending,b],'loop',[cp,s,p,f.add(i,f.c(1)),stop,start,f.c(1)])
 cp,s,p,i,stop,start,pending,b=f.block('allowed',t+['u64']);a=[cp,s,p,i,stop,start,b];f.br(both(f,eq(f,pending,f.c(1)),f.cmp('gt',state(f,s,8),start)),'space',a,'letter',a)
 cp,s,p,i,stop,start,b=f.block('space',['readbuf','mutbuf','mutbuf']+['u64']*4);f.call('_bb_char',[s,p,f.c(32)]);f.j('letter',cp,s,p,i,stop,start,b)
 cp,s,p,i,stop,start,b=f.block('letter',['readbuf','mutbuf','mutbuf']+['u64']*4);f.call('_bb_char',[s,p,b]);f.j('loop',cp,s,p,f.add(i,f.c(1)),stop,start,f.c(0))
 s,start=f.block('finish',['mutbuf','u64']);count=f.sub(state(f,s,8),start);f.ret(f.sel(eq(f,count,f.c(0)),literal(f,'document'),packed(f,start,count)))
 f.block('default');f.ret(literal(f,'document'));out.append(f.end())

def emit_media(out):
 f=F('_bb_media_info',['readbuf','readbuf','mutbuf','u64']);d,cp,s,i=f.p;at=partrow(f,d,i);tag=rd(f,d,at)
 f.br(eq(f,tag,f.c(8)),'file',[d,cp,s,at],'inline_test',[d,cp,s,at,tag])
 d,cp,s,at=f.block('file',['readbuf','readbuf','mutbuf','u64']);f.j('format',cp,s,span(f,d,f.add(at,f.c(8))),span(f,d,f.add(at,f.c(16))),span(f,d,f.add(at,f.c(24))),f.band(rd(f,d,f.add(at,f.c(4))),f.c(1)))
 d,cp,s,at,tag=f.block('inline_test',['readbuf','readbuf','mutbuf','u64','u64']);f.br(eq(f,tag,f.c(11)),'inline',[d,cp,s,at],'image',[cp,s,span(f,d,f.add(at,f.c(8)))])
 d,cp,s,at=f.block('inline',['readbuf','readbuf','mutbuf','u64']);f.j('format',cp,s,span(f,d,f.add(at,f.c(16))),span(f,d,f.add(at,f.c(8))),f.c(0),f.c(0))
 cp,s,url=f.block('image',['readbuf','mutbuf','u64']);f.br(f.cmp('ge',size(f,url),f.c(5)),'prefix',[cp,s,url],'inline_error',[])
 cp,s,url=f.block('prefix',['readbuf','mutbuf','u64']);f.br(bytes_equal(f,cp,off(f,url),b'data:'),'comma',[cp,s,off(f,url),f.add(off(f,url),size(f,url)),f.add(off(f,url),f.c(5))],'inline_error',[])
 cp,s,start,stop,i=f.block('comma',['readbuf','mutbuf']+['u64']*3);f.br(f.cmp('lt',i,stop),'comma_byte',[cp,s,start,stop,i],'inline_error',[])
 cp,s,start,stop,i=f.block('comma_byte',['readbuf','mutbuf']+['u64']*3);b=f.op('buffer.load',[cp,f.cast(i,'usize')],'u8');f.br(eq(f,b,f.c(44,'u8')),'head',[cp,s,start,stop,i],'comma',[cp,s,start,stop,f.add(i,f.c(1))])
 cp,s,start,stop,i=f.block('head',['readbuf','mutbuf']+['u64']*3);headlen=f.sub(f.sub(i,start),f.c(5));f.br(f.cmp('ge',headlen,f.c(13)),'head_bytes',[cp,s,start,stop,i,headlen],'image_error',[])
 cp,s,start,stop,i,headlen=f.block('head_bytes',['readbuf','mutbuf']+['u64']*4);valid=both(f,bytes_equal(f,cp,f.add(start,f.c(5)),b'image/'),bytes_equal(f,cp,f.sub(i,f.c(7)),b';base64'))
 f.br(valid,'format',[cp,s,packed(f,f.add(i,f.c(1)),f.sub(f.sub(stop,i),f.c(1))),packed(f,f.add(start,f.c(5)),f.sub(headlen,f.c(7))),f.c(0),f.c(0)],'image_error',[])
 cp,s,data,mime,filename,present=f.block('format',['readbuf','mutbuf']+['u64']*4);fmt=f.call('_bb_format',[cp,mime,filename,present])
 f.br(good(f,fmt),'source',[cp,s,data,filename,present,fmt],'return',[fmt])
 cp,s,data,filename,present,fmt=f.block('source',['readbuf','mutbuf']+['u64']*4)
 for at,value in [(88,fmt),(96,data),(104,filename),(112,present)]:put(f,s,at,value)
 f.br(f.cmp('ge',size(f,data),f.c(5)),'source_prefix',[cp,s,data],'base64',[cp,s,data])
 cp,s,data=f.block('source_prefix',['readbuf','mutbuf','u64']);f.br(bytes_equal(f,cp,off(f,data),b's3://'),'s3',[cp,s,data],'base64',[cp,s,data])
 cp,s,data=f.block('s3',['readbuf','mutbuf','u64']);result=f.cast(f.call('pc_bedrock_s3_uri_validate',[cp,f.cast(off(f,data),'u32'),f.cast(size(f,data),'u32')],'u32'),'u64');put(f,s,120,f.c(1));f.br(eq(f,result,f.c(0)),'kind',[s],'s3_error',[])
 cp,s,data=f.block('base64',['readbuf','mutbuf','u64']);result=f.cast(f.call('pc_base64_decoded_range_len',[cp,f.cast(off(f,data),'usize'),f.cast(size(f,data),'usize')],'u32'),'u64');put(f,s,120,f.c(0));f.br(good(f,result),'size',[s,result],'base64_error',[])
 s,result=f.block('size',['mutbuf','u64']);f.br(both(f,f.cmp('gt',result,f.c(0)),f.cmp('le',result,f.c(20*1024*1024))),'kind',[s],'size_error',[])
 s,=f.block('kind',['mutbuf']);fmt=state(f,s,88);kind=f.c(3)
 for j,(_,k,_) in enumerate(FORMATS):kind=f.sel(eq(f,fmt,f.c(j+1)),f.c(k),kind)
 f.ret(kind)
 for label,code in [('inline_error',IMAGE_INLINE),('image_error',IMAGE_INVALID),('s3_error',S3),('base64_error',BASE64),('size_error',MEDIA_SIZE)]:f.block(label);f.ret(f.c(code))
 result,=f.block('return',['u64']);f.ret(result);out.append(f.end())

def emit_parts(out):
 f=F('_bb_redacted',['readbuf','mutbuf','mutbuf','u64'],alloc=True);cp,s,p,sp=f.p;start=state(f,s,8);count=f.mul(f.div(f.add(size(f,sp),f.c(2)),f.c(3)),f.c(4));put(f,s,8,f.add(start,count));put(f,s,80,f.sel(eq(f,count,f.c(0)),f.c(0),packed(f,start,count)))
 f.br(eq(f,state(f,s,16),f.c(1)),'allocate',[cp,p,sp,start],'done',[])
 cp,p,sp,start=f.block('allocate',['readbuf','mutbuf','u64','u64']);owner,ok=alloc(f,size(f,sp));f.br(ok,'copy_start',[cp,p,sp,start,owner],'alloc_error',[owner])
 cp,p,sp,start,owner=f.block('copy_start',['readbuf','mutbuf','u64','u64','buffer']);q=loan(f,owner,True);f.j('copy',cp,p,sp,start,owner,q,f.c(0));t=['readbuf','mutbuf','u64','u64','buffer','mutbuf','u64']
 a=f.block('copy',t);cp,p,sp,start,owner,q,i=a;f.br(f.cmp('lt',i,size(f,sp)),'byte',a,'encode',[p,start,owner,q])
 cp,p,sp,start,owner,q,i=f.block('byte',t);b=f.op('buffer.load',[cp,f.cast(f.add(off(f,sp),i),'usize')],'u8');f.op('buffer.store',[q,f.cast(i,'usize'),b]);f.j('copy',cp,p,sp,start,owner,q,f.add(i,f.c(1)))
 p,start,owner,q=f.block('encode',['mutbuf','u64','buffer','mutbuf']);end(f,q);r=loan(f,owner);result=f.call('pc_base64_encode_at',[r,p,f.cast(start,'usize')],'u32');end(f,r);clear(f,owner);f.ret(f.sel(f.cmp('lt',result,f.c(0x80000000,'u32')),f.c(0),f.c(BAD)))
 owner,=f.block('alloc_error',['buffer']);cleanup(f,[owner],f.c(ALLOC));f.block('done');f.ret(f.c(0));out.append(f.end())
 t=['readbuf','readbuf','mutbuf','mutbuf','mutbuf']+['u64']*3
 f=F('_bb_part',t,alloc=True);d,cp,s,n,p,i,parent,emit=f.p;at=partrow(f,d,i);tag=rd(f,d,at)
 media=either(f,*[eq(f,tag,f.c(x)) for x in [5,6,8,11]])
 f.br(media,'media',f.p,'supported',f.p+[tag])
 a=f.block('media',t);d,cp,s,n,p,i,parent,emit=a;kind=f.call('_bb_media_info',[d,cp,s,i]);f.br(good(f,kind),'media_emit',a+[kind],'return',[kind])
 a=f.block('media_emit',t+['u64']);d,cp,s,n,p,i,parent,emit,kind=a;f.br(eq(f,emit,f.c(1)),'media_body',[cp,s,n,p,parent,kind],'return',[kind])
 cp,s,n,p,parent,kind=f.block('media_body',['readbuf','mutbuf','mutbuf','mutbuf','u64','u64']);fmt=state(f,s,88);formatspan=literal(f,'mpg')
 for j,(_,_,word) in enumerate(FORMATS):formatspan=f.sel(eq(f,fmt,f.c(j+1)),literal(f,word),formatspan)
 key=f.sel(eq(f,kind,f.c(1)),literal(f,'image'),f.sel(eq(f,kind,f.c(2)),literal(f,'document'),literal(f,'video')))
 root=node(f,s,n,parent,'',7);body=node(f,s,n,root,key,7);string(f,s,n,body,'format',formatspan)
 f.br(eq(f,kind,f.c(2)),'document',[cp,s,n,p,kind,root,body],'media_source',[s,n,kind,root,body])
 cp,s,n,p,kind,root,body=f.block('document',['readbuf','mutbuf','mutbuf','mutbuf']+['u64']*3);name=f.call('_bb_docname',[cp,s,p,state(f,s,104),state(f,s,112)]);string(f,s,n,body,'name',name);f.j('media_source',s,n,kind,root,body)
 s,n,kind,root,body=f.block('media_source',['mutbuf','mutbuf']+['u64']*3);src=node(f,s,n,body,'source',7);data=rebase(f,state(f,s,96),state(f,s,24));f.br(eq(f,state(f,s,120),f.c(1)),'s3',[s,n,kind,root,body,src,data],'bytes',[s,n,kind,root,body,src,data])
 s,n,kind,root,body,src,data=f.block('s3',['mutbuf','mutbuf']+['u64']*5);loc=node(f,s,n,src,'s3Location',7);string(f,s,n,loc,'uri',data);close(f,s,n,loc);f.j('media_end',s,n,kind,root,body,src)
 s,n,kind,root,body,src,data=f.block('bytes',['mutbuf','mutbuf']+['u64']*5);string(f,s,n,src,'bytes',data);f.j('media_end',s,n,kind,root,body,src)
 s,n,kind,root,body,src=f.block('media_end',['mutbuf','mutbuf']+['u64']*4)
 for x in [src,body,root]:close(f,s,n,x)
 f.ret(kind)
 a=f.block('supported',t+['u64']);d,cp,s,n,p,i,parent,emit,tag=a;allowed=either(f,*[eq(f,tag,f.c(x)) for x in [0,1,4]])
 f.br(allowed,'emit',a,'unsupported',[tag])
 tag,=f.block('unsupported',['u64']);f.ret(f.sel(eq(f,tag,f.c(9)),f.c(FOREIGN),f.c(CONTENT)))
 a=f.block('emit',t+['u64']);d,cp,s,n,p,i,parent,emit,tag=a;f.br(eq(f,emit,f.c(1)),'text_test',a[:-2]+[tag],'zero',[])
 d,cp,s,n,p,i,parent,tag=f.block('text_test',t);at=partrow(f,d,i);f.br(eq(f,tag,f.c(4)),'text',[d,s,n,parent,at],'reasoning_test',[d,cp,s,n,p,parent,at,tag])
 d,s,n,parent,at=f.block('text',['readbuf','mutbuf','mutbuf','u64','u64']);textnode(f,s,n,parent,contextspan(f,d,f.add(at,f.c(8)),s));f.ret(f.c(0))
 d,cp,s,n,p,parent,at,tag=f.block('reasoning_test',t);f.br(eq(f,tag,f.c(0)),'reasoning',[d,s,n,parent,at],'redacted',[d,cp,s,n,p,parent,at])
 d,s,n,parent,at=f.block('reasoning',['readbuf','mutbuf','mutbuf','u64','u64']);root=node(f,s,n,parent,'',7);rc=node(f,s,n,root,'reasoningContent',7);rt=node(f,s,n,rc,'reasoningText',7);f.br(eq(f,f.band(rd(f,d,f.add(at,f.c(4))),f.c(1)),f.c(1)),'signature',[d,s,n,at,root,rc,rt],'reasoning_text',[d,s,n,at,root,rc,rt])
 d,s,n,at,root,rc,rt=f.block('signature',['readbuf','mutbuf','mutbuf']+['u64']*4);string(f,s,n,rt,'signature',contextspan(f,d,f.add(at,f.c(16)),s));f.j('reasoning_text',d,s,n,at,root,rc,rt)
 d,s,n,at,root,rc,rt=f.block('reasoning_text',['readbuf','mutbuf','mutbuf']+['u64']*4);string(f,s,n,rt,'text',contextspan(f,d,f.add(at,f.c(8)),s))
 for x in [rt,rc,root]:close(f,s,n,x)
 f.ret(f.c(0))
 d,cp,s,n,p,parent,at=f.block('redacted',['readbuf','readbuf','mutbuf','mutbuf','mutbuf','u64','u64']);status=f.call('_bb_redacted',[cp,s,p,span(f,d,f.add(at,f.c(8)))]);f.br(eq(f,status,f.c(0)),'redacted_body',[s,n,parent],'return',[status])
 s,n,parent=f.block('redacted_body',['mutbuf','mutbuf','u64']);root=node(f,s,n,parent,'',7);rc=node(f,s,n,root,'reasoningContent',7);string(f,s,n,rc,'redactedContent',state(f,s,80));close(f,s,n,rc);close(f,s,n,root);f.ret(f.c(0))
 f.block('zero');f.ret(f.c(0));result,=f.block('return',['u64']);f.ret(result);out.append(f.end())

def emit_tool_result(out):
 t=['readbuf','mutbuf','mutbuf','mutbuf','u64','u64'];f=F('_bb_tool_inner',t,alloc=True);cp,s,n,p,raw,parent=f.p;f.j('first',*f.p,off(f,raw))
 a=f.block('first',t+['u64']);cp,s,n,p,raw,parent,i=a;f.br(f.cmp('lt',i,f.add(off(f,raw),size(f,raw))),'byte',a,'fallback',a[:-1])
 a=f.block('byte',t+['u64']);cp,s,n,p,raw,parent,i=a;b=f.cast(f.op('buffer.load',[cp,f.cast(i,'usize')],'u8'),'u64');space=either(f,*[eq(f,b,f.c(x)) for x in [32,9,10,13]])
 f.br(space,'first',a[:-1]+[f.add(i,f.c(1))],'candidate',a[:-1]+[b])
 a=f.block('candidate',t+['u64']);f.br(eq(f,a[-1],f.c(123)),'raw_alloc',a[:-1],'fallback',a[:-1])
 a=f.block('raw_alloc',t);cp,s,n,p,raw,parent=a;o,ok=alloc(f,size(f,raw));f.br(ok,'meta_alloc',a+[o],'raw_alloc_error',[o])
 a=f.block('meta_alloc',t+['buffer']);cp,s,n,p,raw,parent,o=a;m,ok=alloc(f,f.c(16));f.br(ok,'copy_start',a+[m],'meta_alloc_error',[o,m])
 a=f.block('copy_start',t+['buffer','buffer']);cp,s,n,p,raw,parent,o,m=a;q=loan(f,o,True);f.j('copy',*a,q,f.c(0));lt=t+['buffer','buffer','mutbuf','u64']
 a=f.block('copy',lt);cp,s,n,p,raw,parent,o,m,q,i=a;f.br(f.cmp('lt',i,size(f,raw)),'copy_byte',a,'parse_size',a[:-1])
 a=f.block('copy_byte',lt);cp,s,n,p,raw,parent,o,m,q,i=a;b=f.op('buffer.load',[cp,f.cast(f.add(off(f,raw),i),'usize')],'u8');f.op('buffer.store',[q,f.cast(i,'usize'),b]);f.j('copy',*a[:-1],f.add(i,f.c(1)))
 a=f.block('parse_size',t+['buffer','buffer','mutbuf']);cp,s,n,p,raw,parent,o,m,q=a;end(f,q);src=loan(f,o);meta=loan(f,m,True);status=f.cast(f.call('pc_json_forest_size',[src,meta],'u32'),'u64');end(f,src,meta)
 f.br(eq(f,status,f.c(0)),'sized',a[:-1],'parse_error',a[:-1]+[status])
 a=f.block('parse_error',t+['buffer','buffer','u64']);cp,s,n,p,raw,parent,o,m,status=a;fallback=either(f,*[eq(f,status,f.c(x)) for x in [0x80000001,0x80000003,0x80000004]])
 mapped=f.sel(eq(f,status,f.c(0x80000b02)),f.c(ALLOC),f.sel(eq(f,status,f.c(0x80000b03)),f.c(LIMIT),f.c(BAD)))
 clear(f,m);clear(f,o);f.br(fallback,'fallback',a[:6],'return',[mapped])
 a=f.block('sized',t+['buffer','buffer']);cp,s,n,p,raw,parent,o,m=a;meta=loan(f,m);count=rd(f,meta,f.c(0));bytesn=rd(f,meta,f.c(4));bytesp=rd(f,meta,f.c(8));end(f,meta)
 wrapper=node(f,s,n,parent,'',7);f.br(eq(f,state(f,s,16),f.c(1)),'nodes_alloc',[s,n,p,wrapper,o,m,bytesn,bytesp],'measure',[s,n,wrapper,o,m,count,bytesp])
 s,n,wrapper,o,m,count,bytesp=f.block('measure',['mutbuf','mutbuf','u64','buffer','buffer','u64','u64']);put(f,s,0,f.add(state(f,s,0),count));put(f,s,8,f.add(state(f,s,8),bytesp));close(f,s,n,wrapper);cleanup(f,[m,o],f.c(0))
 s,n,p,wrapper,o,m,bytesn,bytesp=f.block('nodes_alloc',['mutbuf','mutbuf','mutbuf','u64','buffer','buffer','u64','u64']);no,ok=alloc(f,bytesn);f.br(ok,'pool_alloc',[s,n,p,wrapper,o,m,no,bytesp],'nodes_alloc_error',[o,m,no])
 s,n,p,wrapper,o,m,no,bytesp=f.block('pool_alloc',['mutbuf','mutbuf','mutbuf','u64','buffer','buffer','buffer','u64']);po,ok=alloc(f,bytesp);f.br(ok,'parse',[s,n,p,wrapper,o,m,no,po],'pool_alloc_error',[o,m,no,po])
 s,n,p,wrapper,o,m,no,po=f.block('parse',['mutbuf','mutbuf','mutbuf','u64']+['buffer']*4);src=loan(f,o);nm=loan(f,no,True);pm=loan(f,po,True);meta=loan(f,m,True);status=f.cast(f.call('pc_json_forest_parse',[src,nm,pm,meta],'u32'),'u64');end(f,src,nm,pm,meta)
 f.br(eq(f,status,f.c(0)),'import',[s,n,p,wrapper,o,m,no,po],'parse_failed',[o,m,no,po,status])
 s,n,p,wrapper,o,m,no,po=f.block('import',['mutbuf','mutbuf','mutbuf','u64']+['buffer']*4);ns=loan(f,no);ps=loan(f,po);base=state(f,s,8);append(f,s,p,ps,f.c(0),length(f,ps));f.call('_bb_import',[s,n,ns,f.c(0),wrapper,literal(f,'json'),base]);end(f,ns,ps);close(f,s,n,wrapper);cleanup(f,[po,no,m,o],f.c(0))
 o,m,no,po,status=f.block('parse_failed',['buffer']*4+['u64']);cleanup(f,[po,no,m,o],f.sel(eq(f,status,f.c(0x80000b02)),f.c(ALLOC),f.c(BAD)))
 for label,count in [('raw_alloc_error',1),('meta_alloc_error',2),('nodes_alloc_error',3),('pool_alloc_error',4)]:owners=f.block(label,['buffer']*count);cleanup(f,list(reversed(owners)),f.c(ALLOC))
 cp,s,n,p,raw,parent=f.block('fallback',t);textnode(f,s,n,parent,rebase(f,raw,state(f,s,24)));f.ret(f.c(0));status,=f.block('return',['u64']);f.ret(status);out.append(f.end())

def emit_messages(out):
 t=['readbuf','readbuf','mutbuf','mutbuf','mutbuf','u64'];f=F('_bb_plan',t,alloc=True);d,cp,s,n,p,m=f.p;at=msgrow(f,d,m)
 for pos,val in [(128,NONE),(136,0),(144,NONE),(152,0),(160,NONE),(168,0),(176,NONE)]:put(f,s,pos,f.c(val))
 f.br(eq(f,rd(f,d,f.add(at,f.c(4))),f.c(2)),'start',f.p,'roles',f.p)
 d,cp,s,n,p,m=f.block('start',t);at=msgrow(f,d,m);start=rd(f,d,f.add(at,f.c(16)));f.j('loop',d,cp,s,n,p,m,start,f.add(start,rd(f,d,f.add(at,f.c(20)))));lt=t+['u64']*2
 a=f.block('loop',lt);d,cp,s,n,p,m,i,stop=a;f.br(f.cmp('lt',i,stop),'part',a,'roles',a[:6])
 a=f.block('part',lt);d,cp,s,n,p,m,i,stop=a;kind=f.call('_bb_part',[d,cp,s,n,p,i,f.c(0),f.c(0)]);f.br(good(f,kind),'count',a+[kind],'return',[kind])
 d,cp,s,n,p,m,i,stop,kind=f.block('count',lt+['u64']);first=state(f,s,128);text=eq(f,rd(f,d,partrow(f,d,i)),f.c(4));put(f,s,128,f.sel(both(f,eq(f,first,f.c(NONE)),text),i,first))
 for k,pos in [(1,136),(2,152),(3,168)]:match=eq(f,kind,f.c(k));put(f,s,pos,f.add(state(f,s,pos),f.bit(match)));put(f,s,pos+8,f.sel(match,i,state(f,s,pos+8)))
 f.j('loop',d,cp,s,n,p,m,f.add(i,f.c(1)),stop)
 d,cp,s,n,p,m=f.block('roles',t);at=msgrow(f,d,m);role=rd(f,d,at);content=rd(f,d,f.add(at,f.c(4)));toolbad=both(f,eq(f,role,f.c(4)),f.cmp('ne',content,f.c(1)))
 f.br(toolbad,'tool_error',[],'media_role',[s,role])
 s,role=f.block('media_role',['mutbuf','u64']);count=f.add(f.add(state(f,s,136),state(f,s,152)),state(f,s,168));f.ret(f.sel(both(f,f.cmp('ne',role,f.c(2)),f.cmp('ne',count,f.c(0))),f.c(MEDIA_ROLE),f.c(0)))
 f.block('tool_error');f.ret(f.c(TOOL_TEXT));status,=f.block('return',['u64']);f.ret(status);out.append(f.end())
 t=['readbuf','readbuf','readbuf','mutbuf','mutbuf','mutbuf','u64','u64'];f=F('_bb_content',t,alloc=True);d,cp,v,s,n,p,m,parent=f.p;status=f.call('_bb_plan',[d,cp,s,n,p,m]);f.br(eq(f,status,f.c(0)),'role',f.p,'return',[status])
 a=f.block('role',t);d,cp,v,s,n,p,m,parent=a;at=msgrow(f,d,m);f.br(eq(f,rd(f,d,at),f.c(4)),'tool',a,'kind',a)
 d,cp,v,s,n,p,m,parent=f.block('tool',t);at=msgrow(f,d,m);root=node(f,s,n,parent,'',7);result=node(f,s,n,root,'toolResult',7);content=node(f,s,n,result,'content',6);put(f,s,72,f.c(1));status=f.call('_bb_tool_inner',[cp,s,n,p,span(f,d,f.add(at,f.c(8))),content])
 f.br(eq(f,status,f.c(0)),'tool_end',[d,s,n,at,root,result,content],'return',[status])
 d,s,n,at,root,result,content=f.block('tool_end',['readbuf','mutbuf','mutbuf']+['u64']*4);close(f,s,n,content);string(f,s,n,result,'toolUseId',contextspan(f,d,f.add(at,f.c(36)),s));close(f,s,n,result);close(f,s,n,root);f.ret(f.c(0))
 a=f.block('kind',t);d,cp,v,s,n,p,m,parent=a;at=msgrow(f,d,m);kind=rd(f,d,f.add(at,f.c(4)));f.br(eq(f,kind,f.c(1)),'text',a,'parts_test',a+[kind])
 a=f.block('text',t);d,cp,v,s,n,p,m,parent=a;textnode(f,s,n,parent,contextspan(f,d,f.add(msgrow(f,d,m),f.c(8)),s));f.j('calls',*a)
 a=f.block('parts_test',t+['u64']);f.br(eq(f,a[-1],f.c(2)),'parts_start',a[:-1],'calls',a[:-1])
 a=f.block('parts_start',t);d,cp,v,s,n,p,m,parent=a;at=msgrow(f,d,m);i=rd(f,d,f.add(at,f.c(16)));stop=f.add(i,rd(f,d,f.add(at,f.c(20))));f.j('parts',*a,i,stop);lt=t+['u64']*2
 a=f.block('parts',lt);d,cp,v,s,n,p,m,parent,i,stop=a;f.br(f.cmp('lt',i,stop),'first_text',a,'calls',a[:8])
 a=f.block('first_text',lt);d,cp,v,s,n,p,m,parent,i,stop=a;f.br(eq(f,i,state(f,s,128)),'move1',a,'ordinary',a)
 for k,pos in [(1,136),(2,152),(3,168)]:
  label='move'+str(k);nextlabel='move'+str(k+1) if k<3 else 'ordinary';a=f.block(label,lt);d,cp,v,s,n,p,m,parent,i,stop=a;chosen=both(f,eq(f,state(f,s,pos),f.c(1)),f.cmp('gt',state(f,s,pos+8),i));f.br(chosen,'moved'+str(k),a,nextlabel,a)
  a=f.block('moved'+str(k),lt);d,cp,v,s,n,p,m,parent,i,stop=a;status=f.call('_bb_part',[d,cp,s,n,p,state(f,s,pos+8),parent,f.c(1)]);f.br(good(f,status),nextlabel,a,'return',[status])
 a=f.block('ordinary',lt);d,cp,v,s,n,p,m,parent,i,stop=a;skip=f.c(False,'bool')
 for pos in [136,152,168]:skip=either(f,skip,both(f,eq(f,state(f,s,pos),f.c(1)),eq(f,state(f,s,pos+8),i),f.cmp('gt',i,state(f,s,128))))
 f.br(skip,'parts_next',a,'regular',a)
 a=f.block('regular',lt);d,cp,v,s,n,p,m,parent,i,stop=a;status=f.call('_bb_part',[d,cp,s,n,p,i,parent,f.c(1)]);f.br(good(f,status),'parts_next',a,'return',[status])
 a=f.block('parts_next',lt);f.j('parts',*a[:-2],f.add(a[-2],f.c(1)),a[-1])
 a=f.block('calls',t);d,cp,v,s,n,p,m,parent=a;at=msgrow(f,d,m);count=rd(f,d,f.add(at,f.c(28)));start=rd(f,d,f.add(at,f.c(24)));has=eq(f,count,f.c(0));kind=rd(f,d,f.add(at,f.c(4)))
 empty=both(f,has,either(f,eq(f,kind,f.c(0)),both(f,eq(f,kind,f.c(2)),eq(f,rd(f,d,f.add(at,f.c(20))),f.c(0)))))
 f.br(empty,'empty',[s,n,parent],'call_loop',[d,v,s,n,parent,start,f.add(start,count)])
 s,n,parent=f.block('empty',['mutbuf','mutbuf','u64']);textnode(f,s,n,parent,f.c(0));f.ret(f.c(0))
 ct=['readbuf','readbuf','mutbuf','mutbuf']+['u64']*3;a=f.block('call_loop',ct);d,v,s,n,parent,i,stop=a;f.br(f.cmp('lt',i,stop),'call',a,'done',[])
 d,v,s,n,parent,i,stop=f.block('call',ct);at=callrow(f,d,i);root=node(f,s,n,parent,'',7);use=node(f,s,n,root,'toolUse',7);f.call('_bb_import',[s,n,v,rd(f,d,f.add(at,f.c(16))),use,literal(f,'input'),state(f,s,32)]);string(f,s,n,use,'name',contextspan(f,d,f.add(at,f.c(8)),s));string(f,s,n,use,'toolUseId',contextspan(f,d,at,s));close(f,s,n,use);close(f,s,n,root);put(f,s,72,f.c(1));f.j('call_loop',d,v,s,n,parent,f.add(i,f.c(1)),stop)
 f.block('done');f.ret(f.c(0));status,=f.block('return',['u64']);f.ret(status);out.append(f.end())
 t=['readbuf','readbuf','readbuf','readbuf','mutbuf','mutbuf','mutbuf','u64'];f=F('_bb_messages',t,alloc=True);d,cp,v,r,s,n,p,parent=f.p;start=state(f,s,64);total=rd(f,d,f.c(4));f.br(f.cmp('lt',start,total),'array',f.p+[start,total],'empty',[])
 a=f.block('array',t+['u64']*2);d,cp,v,r,s,n,p,parent,start,total=a;array=node(f,s,n,parent,'messages',6);f.j('group',d,cp,v,r,s,n,p,array,start,total);lt=t+['u64']*2
 a=f.block('group',lt);d,cp,v,r,s,n,p,array,i,total=a;role=f.bit(eq(f,rd(f,d,msgrow(f,d,i)),f.c(3)));obj=node(f,s,n,array,'',7);content=node(f,s,n,obj,'content',6);f.j('message',*a,role,obj,content);mt=lt+['u64']*3
 a=f.block('message',mt);d,cp,v,r,s,n,p,array,i,total,role,obj,content=a;status=f.call('_bb_content',[d,cp,v,s,n,p,i,content]);f.br(eq(f,status,f.c(0)),'next',a,'return',[status])
 a=f.block('next',mt);d,cp,v,r,s,n,p,array,i,total,role,obj,content=a;nexti=f.add(i,f.c(1));f.br(f.cmp('lt',nexti,total),'next_role',a[:8]+[nexti,total,role,obj,content],'group_end',a[:8]+[nexti,total,role,obj,content])
 a=f.block('next_role',mt);d,cp,v,r,s,n,p,array,i,total,role,obj,content=a;nextrole=f.bit(eq(f,rd(f,d,msgrow(f,d,i)),f.c(3)));f.br(eq(f,role,nextrole),'message',a,'group_end',a)
 a=f.block('group_end',mt);d,cp,v,r,s,n,p,array,i,total,role,obj,content=a;close(f,s,n,content);string(f,s,n,obj,'role',f.sel(eq(f,role,f.c(1)),literal(f,'assistant'),literal(f,'user')));close(f,s,n,obj);f.br(f.cmp('lt',i,total),'group',a[:10],'trailing',[r,s,n,array,role])
 r,s,n,array,role=f.block('trailing',['readbuf','mutbuf','mutbuf','u64','u64']);inject=both(f,eq(f,role,f.c(1)),f.cmp('ne',f.band(rd(f,r,f.c(4)),f.c(32)),f.c(0)));f.br(inject,'inject',[s,n,array],'finish',[s,n,array])
 s,n,array=f.block('inject',['mutbuf','mutbuf','u64']);obj=node(f,s,n,array,'',7);content=node(f,s,n,obj,'content',6);textnode(f,s,n,content,literal(f,'.'));close(f,s,n,content);string(f,s,n,obj,'role',literal(f,'user'));close(f,s,n,obj);f.j('finish',s,n,array)
 s,n,array=f.block('finish',['mutbuf','mutbuf','u64']);close(f,s,n,array);f.ret(f.c(0));f.block('empty');f.ret(f.c(NO_MESSAGES));status,=f.block('return',['u64']);f.ret(status);out.append(f.end())

def emit_system(out):
 t=['readbuf','readbuf','readbuf','mutbuf','mutbuf'];f=F('_bb_system',t);d,cp,r,s,p=f.p;system=span(f,r,f.c(16));put(f,s,56,rebase(f,system,state(f,s,32)));count=rd(f,d,f.c(4));f.br(f.cmp('gt',count,f.c(1)),'first',f.p,'done',[])
 d,cp,r,s,p=f.block('first',t);f.br(eq(f,rd(f,d,f.c(64)),f.c(0)),'skip',[d,cp,s,p],'done',[])
 d,cp,s,p=f.block('skip',['readbuf','readbuf','mutbuf','mutbuf']);put(f,s,64,f.c(1));f.br(eq(f,size(f,state(f,s,56)),f.c(0)),'content',[d,cp,s,p],'done',[])
 d,cp,s,p=f.block('content',['readbuf','readbuf','mutbuf','mutbuf']);kind=rd(f,d,f.c(68));f.br(eq(f,kind,f.c(1)),'text',[d,s],'parts_test',[d,cp,s,p,kind])
 d,s=f.block('text',['readbuf','mutbuf']);put(f,s,56,contextspan(f,d,f.c(72),s));f.ret(f.c(0))
 d,cp,s,p,kind=f.block('parts_test',['readbuf','readbuf','mutbuf','mutbuf','u64']);f.br(eq(f,kind,f.c(2)),'parts',[d,cp,s,p],'done',[])
 d,cp,s,p=f.block('parts',['readbuf','readbuf','mutbuf','mutbuf']);i=rd(f,d,f.c(80));f.j('loop',d,cp,s,p,i,f.add(i,rd(f,d,f.c(84))),state(f,s,8),f.c(0));lt=['readbuf','readbuf','mutbuf','mutbuf']+['u64']*4
 a=f.block('loop',lt);d,cp,s,p,i,stop,start,joined=a;f.br(f.cmp('lt',i,stop),'part',a,'finish',[s,start])
 a=f.block('part',lt);d,cp,s,p,i,stop,start,joined=a;f.br(eq(f,rd(f,d,partrow(f,d,i)),f.c(4)),'separator',a,'error',[])
 a=f.block('separator',lt);d,cp,s,p,i,stop,start,joined=a;f.br(eq(f,joined,f.c(0)),'append',a,'space',a)
 a=f.block('space',lt);d,cp,s,p,i,stop,start,joined=a;f.call('_bb_char',[s,p,f.c(32)]);f.j('append',*a)
 d,cp,s,p,i,stop,start,joined=f.block('append',lt);raw=span(f,d,f.add(partrow(f,d,i),f.c(8)));append(f,s,p,cp,off(f,raw),size(f,raw));f.j('loop',d,cp,s,p,f.add(i,f.c(1)),stop,start,f.c(1))
 s,start=f.block('finish',['mutbuf','u64']);count=f.sub(state(f,s,8),start);put(f,s,56,f.sel(eq(f,count,f.c(0)),f.c(0),packed(f,start,count)));f.ret(f.c(0))
 f.block('done');f.ret(f.c(0));f.block('error');f.ret(f.c(SYSTEM_TEXT));out.append(f.end())

def emit_tools(out):
 t=['readbuf','readbuf','readbuf','readbuf','mutbuf','mutbuf','u64'];f=F('_bb_tools',t);d,cp,v,r,s,n,parent=f.p
 f.br(eq(f,state(f,s,48),f.c(1)),'count',f.p,'done',[])
 a=f.block('count',t);d,cp,v,r,s,n,parent=a;count=rd(f,d,f.c(16));f.br(eq(f,count,f.c(0)),'noop_test',a,'choice_test',a)
 a=f.block('noop_test',t);d,cp,v,r,s,n,parent=a;f.br(eq(f,state(f,s,72),f.c(1)),'noop',a,'done',[])
 a=f.block('noop',t);d,cp,v,r,s,n,parent=a;put(f,s,40,f.c(1));f.j('config',*a)
 a=f.block('choice_test',t);d,cp,v,r,s,n,parent=a;f.br(eq(f,rd(f,d,f.c(24)),f.c(4)),'find',a+[f.c(0)],'config',a)
 a=f.block('find',t+['u64']);d,cp,v,r,s,n,parent,i=a;f.br(f.cmp('lt',i,rd(f,d,f.c(16))),'name',a,'forced_error',[])
 a=f.block('name',t+['u64']);d,cp,v,r,s,n,parent,i=a;name=span(f,d,toolrow(f,d,i));want=span(f,d,f.c(28));equal=f.call('_vf_compare',[cp,f.cast(off(f,name),'usize'),f.cast(size(f,name),'usize'),f.cast(off(f,want),'usize'),f.cast(size(f,want),'usize')],'u32');f.br(eq(f,equal,f.c(0,'u32')),'config',a[:-1],'find',a[:-1]+[f.add(i,f.c(1))])
 a=f.block('config',t);d,cp,v,r,s,n,parent=a;config=node(f,s,n,parent,'toolConfig',7);choice=rd(f,d,f.c(24));emitchoice=both(f,eq(f,state(f,s,40),f.c(0)),either(f,*[eq(f,choice,f.c(x)) for x in [1,3,4]]));f.br(emitchoice,'choice',[d,v,r,s,n,config,choice],'tools',[d,v,r,s,n,config])
 d,v,r,s,n,config,choice=f.block('choice',['readbuf']*3+['mutbuf','mutbuf','u64','u64']);obj=node(f,s,n,config,'toolChoice',7);key=f.sel(eq(f,choice,f.c(1)),literal(f,'auto'),f.sel(eq(f,choice,f.c(3)),literal(f,'any'),literal(f,'tool')));val=node(f,s,n,obj,key,7);f.br(eq(f,choice,f.c(4)),'forced',[d,v,r,s,n,config,obj,val],'choice_end',[d,v,r,s,n,config,obj,val])
 d,v,r,s,n,config,obj,val=f.block('forced',['readbuf']*3+['mutbuf','mutbuf']+['u64']*3);string(f,s,n,val,'name',contextspan(f,d,f.c(28),s));f.j('choice_end',d,v,r,s,n,config,obj,val)
 d,v,r,s,n,config,obj,val=f.block('choice_end',['readbuf']*3+['mutbuf','mutbuf']+['u64']*3);close(f,s,n,val);close(f,s,n,obj);f.j('tools',d,v,r,s,n,config)
 d,v,r,s,n,config=f.block('tools',['readbuf']*3+['mutbuf','mutbuf','u64']);array=node(f,s,n,config,'tools',6);f.br(eq(f,state(f,s,40),f.c(1)),'noop_body',[r,s,n,config,array],'loop',[d,v,r,s,n,config,array,f.c(0)])
 r,s,n,config,array=f.block('noop_body',['readbuf','mutbuf','mutbuf','u64','u64']);root=node(f,s,n,array,'',7);spec=node(f,s,n,root,'toolSpec',7);string(f,s,n,spec,'description',literal(f,'Internal placeholder function. Do not call this function.'));schema=node(f,s,n,spec,'inputSchema',7);js=node(f,s,n,schema,'json',7);props=node(f,s,n,js,'properties',7);close(f,s,n,props);required=node(f,s,n,js,'required',6);close(f,s,n,required);string(f,s,n,js,'type',literal(f,'object'));close(f,s,n,js);close(f,s,n,schema);string(f,s,n,spec,'name',literal(f,'no_operation'));close(f,s,n,spec);close(f,s,n,root);f.j('cache',r,s,n,config,array)
 lt=['readbuf']*3+['mutbuf','mutbuf']+['u64']*3;a=f.block('loop',lt);d,v,r,s,n,config,array,i=a;f.br(f.cmp('lt',i,rd(f,d,f.c(16))),'definition',a,'cache',[r,s,n,config,array])
 d,v,r,s,n,config,array,i=f.block('definition',lt);at=toolrow(f,d,i);root=node(f,s,n,array,'',7);spec=node(f,s,n,root,'toolSpec',7);string(f,s,n,spec,'description',contextspan(f,d,f.add(at,f.c(8)),s));schema=node(f,s,n,spec,'inputSchema',7);f.call('_bb_import',[s,n,v,rd(f,d,f.add(at,f.c(16))),schema,literal(f,'json'),state(f,s,32)]);close(f,s,n,schema);string(f,s,n,spec,'name',contextspan(f,d,at,s));close(f,s,n,spec);close(f,s,n,root);f.j('loop',d,v,r,s,n,config,array,f.add(i,f.c(1)))
 r,s,n,config,array=f.block('cache',['readbuf','mutbuf','mutbuf','u64','u64']);f.br(f.cmp('ne',f.band(rd(f,r,f.c(4)),f.c(16)),f.c(0)),'cached',[s,n,config,array],'finish',[s,n,config,array])
 s,n,config,array=f.block('cached',['mutbuf','mutbuf','u64','u64']);f.call('_bb_cache',[s,n,array]);f.j('finish',s,n,config,array)
 s,n,config,array=f.block('finish',['mutbuf','mutbuf','u64','u64']);close(f,s,n,array);close(f,s,n,config);f.ret(f.c(0))
 f.block('done');f.ret(f.c(0));f.block('forced_error');f.ret(f.c(FORCED_TOOL));out.append(f.end())

def emit_body(out):
 t=['readbuf']*5+['mutbuf']*3;f=F('_bb_body',t,alloc=True);d,cp,v,vp,r,s,n,p=f.p;f.call('_bb_init',[cp,vp,s,p,state(f,s,48)]);status=f.call('_bb_system',[d,cp,r,s,p]);f.br(eq(f,status,f.c(0)),'root',f.p,'return',[status])
 a=f.block('root',t);d,cp,v,vp,r,s,n,p=a;root=node(f,s,n,f.c(NONE),'',7);additional=rd(f,r,f.c(52));f.br(eq(f,additional,f.c(NONE)),'empty_additional',a,'additional',a+[additional])
 a=f.block('empty_additional',t);d,cp,v,vp,r,s,n,p=a;o=node(f,s,n,f.c(0),'additionalModelRequestFields',7);close(f,s,n,o);f.j('inference',*a)
 a=f.block('additional',t+['u64']);d,cp,v,vp,r,s,n,p,i=a;f.call('_bb_import',[s,n,v,i,f.c(0),literal(f,'additionalModelRequestFields'),state(f,s,32)]);f.j('inference',*a[:-1])
 a=f.block('inference',t);d,cp,v,vp,r,s,n,p=a;flags=rd(f,r,f.c(4));f.br(f.cmp('ne',f.band(flags,f.c(2|4|8|64)),f.c(0)),'inference_body',a+[flags],'messages',a)
 a=f.block('inference_body',t+['u64']);d,cp,v,vp,r,s,n,p,flags=a;o=node(f,s,n,f.c(0),'inferenceConfig',7);f.j('max_test',*a,o);it=t+['u64']*2
 for label,flag,key,at,tag in [('max',2,'maxTokens',24,2),('stop',64,'stopSequences',48,0),('temp',4,'temperature',32,4),('top',8,'topP',40,4)]:
  nextname={'max':'stop_test','stop':'temp_test','temp':'top_test','top':'inference_end'}[label]
  a=f.block(label+'_test',it);d,cp,v,vp,r,s,n,p,flags,o=a;f.br(f.cmp('ne',f.band(flags,f.c(flag)),f.c(0)),label+'_value',a,nextname,a)
  a=f.block(label+'_value',it);d,cp,v,vp,r,s,n,p,flags,o=a
  if label=='stop':f.call('_bb_import',[s,n,v,rd(f,r,f.c(at)),o,literal(f,key),state(f,s,32)])
  else:node(f,s,n,o,key,tag,bits=rd(f,r,f.c(at),8))
  f.j(nextname,*a)
 a=f.block('inference_end',it);d,cp,v,vp,r,s,n,p,flags,o=a;close(f,s,n,o);f.j('messages',*a[:8])
 a=f.block('messages',t);d,cp,v,vp,r,s,n,p=a;status=f.call('_bb_messages',[d,cp,v,r,s,n,p,f.c(0)]);f.br(eq(f,status,f.c(0)),'effort',a,'return',[status])
 a=f.block('effort',t);d,cp,v,vp,r,s,n,p=a;effort=rd(f,r,f.c(60));f.br(f.cmp('ne',effort,f.c(0)),'effort_body',a+[effort],'latency',a)
 a=f.block('effort_body',t+['u64']);d,cp,v,vp,r,s,n,p,effort=a;sp=literal(f,'max')
 for j,name in enumerate(['low','medium','high','xhigh']):sp=f.sel(eq(f,effort,f.c(j+1)),literal(f,name),sp)
 o=node(f,s,n,f.c(0),'outputConfig',7);string(f,s,n,o,'effort',sp);close(f,s,n,o);f.j('latency',*a[:-1])
 a=f.block('latency',t);d,cp,v,vp,r,s,n,p=a;latency=rd(f,r,f.c(56));f.br(both(f,eq(f,state(f,s,48),f.c(1)),f.cmp('ne',latency,f.c(0))),'latency_body',a+[latency],'system',a)
 a=f.block('latency_body',t+['u64']);d,cp,v,vp,r,s,n,p,latency=a;o=node(f,s,n,f.c(0),'performanceConfig',7);string(f,s,n,o,'latency',f.sel(eq(f,latency,f.c(1)),literal(f,'standard'),literal(f,'optimized')));close(f,s,n,o);f.j('system',*a[:-1])
 a=f.block('system',t);d,cp,v,vp,r,s,n,p=a;system=state(f,s,56);f.br(f.cmp('ne',size(f,system),f.c(0)),'system_body',a+[system],'tools',a)
 a=f.block('system_body',t+['u64']);d,cp,v,vp,r,s,n,p,system=a;array=node(f,s,n,f.c(0),'system',6);textnode(f,s,n,array,system);cache=both(f,eq(f,state(f,s,48),f.c(1)),f.cmp('ne',f.band(rd(f,r,f.c(4)),f.c(16)),f.c(0)));f.br(cache,'system_cache',a[:8]+[array],'system_end',a[:8]+[array])
 a=f.block('system_cache',t+['u64']);d,cp,v,vp,r,s,n,p,array=a;f.call('_bb_cache',[s,n,array]);f.j('system_end',*a)
 a=f.block('system_end',t+['u64']);d,cp,v,vp,r,s,n,p,array=a;close(f,s,n,array);f.j('tools',*a[:8])
 a=f.block('tools',t);d,cp,v,vp,r,s,n,p=a;status=f.call('_bb_tools',[d,cp,v,r,s,n,f.c(0)]);close(f,s,n,f.c(0));f.ret(status)
 status,=f.block('return',['u64']);f.ret(status);out.append(f.end())

def report(f,r,s,m):
 model=rebase(f,span(f,r,f.c(8)),state(f,s,32));count=state(f,s,0)
 for at,value in enumerate([count,f.mul(count,f.c(48)),state(f,s,8),f.c(0),off(f,model),size(f,model),state(f,s,40),state(f,s,48)]):wr(f,m,f.c(at*4),value)
def emit_public(out):
 t=['readbuf']*5+['u64']+['mutbuf']*3+['u64'];f=F('_bb_run',t,'u32',alloc=True);d,cp,v,vp,r,stream,n,p,m,writing=f.p;status=f.call('_bb_admit',[d,cp,v,vp,r,stream]);f.br(eq(f,status,f.c(0)),'allocate',f.p,'return',[f.cast(status,'u32')])
 a=f.block('allocate',t);owner,ok=alloc(f,f.c(192));f.br(ok,'measure',a+[owner],'cleanup',[owner,f.c(ALLOC,'u32')]);ot=t+['buffer']
 a=f.block('measure',ot);d,cp,v,vp,r,stream,n,p,m,writing,owner=a;s=loan(f,owner,True);put(f,s,48,stream);status=f.call('_bb_body',[d,cp,v,vp,r,s,n,p]);end(f,s);f.br(eq(f,status,f.c(0)),'profile',a,'cleanup',[owner,f.cast(status,'u32')])
 a=f.block('profile',ot);d,cp,v,vp,r,stream,n,p,m,writing,owner=a;s=loan(f,owner,True);bytesn=f.mul(state(f,s,0),f.c(48));bytesp=state(f,s,8);end(f,s);valid=both(f,f.cmp('le',bytesn,f.c(MAX)),f.cmp('le',bytesp,f.c(MAX)));f.br(valid,'capacity',a+[bytesn,bytesp],'cleanup',[owner,f.c(LIMIT,'u32')]);ct=ot+['u64']*2
 a=f.block('capacity',ct);d,cp,v,vp,r,stream,n,p,m,writing,owner,bytesn,bytesp=a;enough=both(f,f.cmp('ge',length(f,n),bytesn),f.cmp('ge',length(f,p),bytesp));valid=both(f,f.cmp('ge',length(f,m),f.c(32)),either(f,eq(f,writing,f.c(0)),enough));f.br(valid,'mode',a,'cleanup',[owner,f.c(SMALL,'u32')])
 a=f.block('mode',ct);d,cp,v,vp,r,stream,n,p,m,writing,owner,bytesn,bytesp=a;f.br(eq(f,writing,f.c(1)),'private',a,'size_publish',[r,m,owner])
 r,m,owner=f.block('size_publish',['readbuf','mutbuf','buffer']);s=loan(f,owner,True);report(f,r,s,m);end(f,s);f.j('cleanup',owner,f.c(0,'u32'))
 a=f.block('private',ct);d,cp,v,vp,r,stream,n,p,m,writing,owner,bytesn,bytesp=a;no,nok=alloc(f,bytesn);po,pok=alloc(f,bytesp);f.br(both(f,nok,pok),'emit',a+[no,po],'private_cleanup',[owner,no,po,f.c(ALLOC,'u32')]);pt=ct+['buffer']*2
 a=f.block('emit',pt);d,cp,v,vp,r,stream,n,p,m,writing,owner,bytesn,bytesp,no,po=a;s=loan(f,owner,True);nm=loan(f,no,True);pm=loan(f,po,True);put(f,s,16,f.c(1));status=f.call('_bb_body',[d,cp,v,vp,r,s,nm,pm]);end(f,s,nm,pm);f.br(eq(f,status,f.c(0)),'publish',[r,n,p,m,owner,no,po,bytesn,bytesp],'private_cleanup',[owner,no,po,f.cast(status,'u32')])
 r,n,p,m,owner,no,po,bytesn,bytesp=f.block('publish',['readbuf']+['mutbuf']*3+['buffer']*3+['u64']*2);nr=loan(f,no);pr=loan(f,po);f.op('buffer.copy_range',[n,nr,f.c(0,'usize'),f.c(0,'usize'),f.cast(bytesn,'usize')]);f.op('buffer.copy_range',[p,pr,f.c(0,'usize'),f.c(0,'usize'),f.cast(bytesp,'usize')]);end(f,nr,pr);s=loan(f,owner,True);report(f,r,s,m);end(f,s);f.j('private_cleanup',owner,no,po,f.c(0,'u32'))
 owner,no,po,status=f.block('private_cleanup',['buffer']*3+['u32']);cleanup(f,[po,no,owner],status)
 owner,status=f.block('cleanup',['buffer','u32']);cleanup(f,[owner],status)
 status,=f.block('return',['u32']);f.ret(status);out.append(f.end())
 f=F('pc_bedrock_body_write',['readbuf']*5+['u32']+['mutbuf']*3,'u32',alloc=True);a=f.p;f.ret(f.call('_bb_run',a[:5]+[f.cast(a[5],'u64')]+a[6:]+[f.c(1)],'u32'));out.append(f.end())
 f=F('pc_bedrock_body_size',['readbuf']*5+['u32','mutbuf'],'u32',alloc=True);a=f.p;owners=[]
 for _ in range(2):owner,ok=alloc(f,f.c(0));owners.append(owner)
 n,p=[loan(f,x,True) for x in owners];status=f.call('_bb_run',a[:5]+[f.cast(a[5],'u64'),n,p,a[6],f.c(0)],'u32');end(f,n,p);cleanup(f,owners,status);out.append(f.end())

def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--check',action='store_true');a=p.parse_args()
 abi={'schema':'pipecat.hia.abi.v1','dependencies':['services/context','protocol/json_forest','protocol/base64','services/bedrock_s3_uri'],'borrowed_exports':[{'name':name,'max_extent':MAX} for name in ['pc_bedrock_body_size','pc_bedrock_body_write']]}
 for path,text in [(HERE/'bedrock_body.hia',render()),(HERE/'bedrock_body.abi.json',json.dumps(abi,indent=2)+'\n')]:
  if a.check:
   if not path.is_file() or path.read_text()!=text:raise SystemExit('generated source differs: '+str(path))
  else:path.write_text(text)
if __name__=='__main__':main()
