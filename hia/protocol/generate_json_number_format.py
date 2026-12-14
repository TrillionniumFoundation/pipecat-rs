#!/usr/bin/env python3
"""Emit integer-only serde_json Number formatting, pinned to zmij 1.0.23.

The Schubfach calculation and compressed constants are derived from David
Tolnay's zmij. See ../licenses/zmij-MIT.txt. Digit emission is scalar HIA.
"""
from pathlib import Path
import argparse,json
HERE=Path(__file__).resolve().parent
DATA=HERE/'data/json_number_format_zmij.json'
BAD_TAG,BAD_VALUE,SMALL,ALLOC=range(0x80000801,0x80000805)
MAX=(1<<64)-1
class F:
 def __init__(s,name,types,ret='u64',alloc=False):
  s.i=0;s.p=[s.var() for _ in types];p=','.join(v+':'+t for v,t in zip(s.p,types))
  s.lines=['fn '+name+'('+p+') -> ('+ret+') effects('+('alloc,' if alloc else '')+'read,write,trap) entry(entry)','block entry('+p+')']
 def var(s):v='v'+str(s.i);s.i+=1;return v
 def block(s,name,types=()):
  p=[s.var() for _ in types];s.lines.append('block '+name+'('+','.join(v+':'+t for v,t in zip(p,types))+')');return p
 def op(s,name,args=(),typ=None,meta=None):
  rhs=name+'('+','.join(args)+')'+(' '+json.dumps(meta,separators=(',',':')) if meta else '')
  if typ:v=s.var();s.lines.append('  '+v+':'+typ+' = '+rhs);return v
  s.lines.append('  _ = '+rhs)
 def c(s,n,t='u64'):return s.op('const',(),t,{'value':n})
 def call(s,n,args,t='u64'):return s.op('call',args,t,{'function':n})
 def cast(s,v,t):return s.op('int.cast',[v],t,{'mode':'wrap'})
 def cmp(s,n,a,b):return s.op('compare.'+n,[a,b],'bool')
 def sel(s,c,a,b,t='u64'):return s.op('select',[c,a,b],t)
 def calc(s,n,a,b,t='u64'):return s.op(n,[a,b],t)
 def add(s,a,b,t='u64'):return s.calc('int.add.wrap',a,b,t)
 def sub(s,a,b,t='u64'):return s.calc('int.sub.wrap',a,b,t)
 def mul(s,a,b,t='u64'):return s.calc('int.mul.wrap',a,b,t)
 def shr(s,a,b):return s.calc('int.shr.checked',a,b)
 def shl(s,a,b):return s.calc('int.shl.checked',a,b)
 def band(s,a,b):return s.calc('bit.and',a,b)
 def bor(s,a,b):return s.calc('bit.or',a,b)
 def div(s,a,b):return s.calc('int.div.checked',a,b)
 def rem(s,a,b):return s.calc('int.rem.checked',a,b)
 def both(s,a,b):return s.calc('bool.and',a,b,'bool')
 def either(s,a,b):return s.calc('bool.or',a,b,'bool')
 def bit(s,b):return s.sel(b,s.c(1),s.c(0))
 def j(s,n,*a):s.lines.append('  jump '+n+'('+','.join(a)+')')
 def br(s,c,yes,ya,no,na):s.lines.append('  branch '+c+' '+yes+'('+','.join(ya)+') '+no+'('+','.join(na)+')')
 def ret(s,v):s.lines.append('  ret('+v+')')
 def end(s):return '\n'.join(s.lines+['end'])+'\n'
def put(f,w,p,b):return f.call('_jnf_put',[w,p,b])
def literal(f,w,p,text):
 for b in text.encode('ascii'):p=put(f,w,p,f.c(b))
 return p
def get64(f,w,at):return f.call('_jnf_get64',[w,f.c(at)])
def store64(f,w,at,v):return f.call('_jnf_store64',[w,f.c(at),v])
def copydigits(f,w,p,start,stop,count):return f.call('_jnf_digits',[w,p,start,stop,count])
def clear(f,owner):
 q=f.op('borrow.mut',[owner],'mutbuf');f.op('buffer.fill',[q,f.c(0,'u8')]);f.op('loan.end',[q]);f.op('owner.drop',[owner])
def table(name,values):
 f=F(name,['u64']);idx=f.p[0];f.br(f.cmp('lt',idx,f.c(len(values))),'n0',[idx],'invalid',[])
 def node(lo,hi,name):
  x,=f.block(name,['u64'])
  if hi-lo==1:f.ret(f.c(values[lo]));return
  mid=(lo+hi)//2;left=name+'l';right=name+'r';f.br(f.cmp('lt',x,f.c(mid)),left,[x],right,[x]);node(lo,mid,left);node(mid,hi,right)
 node(0,len(values),'n0');f.block('invalid');f.ret(f.c(0));return f.end()
def render():
 data=json.loads(DATA.read_text());parts=['hia-asm.v1 hepta.hia.program.v8 pipecat_json_number_format\n']
 for name,values in [('_jnf_minor',data['minor']),('_jnf_major_hi',[x[0] for x in data['major']]),('_jnf_major_lo',[x[1] for x in data['major']]),('_jnf_fixups',data['fixups'])]:parts.append(table(name,values))
 f=F('_jnf_mulhi',['u64','u64']);a,b=f.p
 a0=f.band(a,f.c(0xffffffff));a1=f.shr(a,f.c(32));b0=f.band(b,f.c(0xffffffff));b1=f.shr(b,f.c(32))
 w0=f.mul(a0,b0);t=f.add(f.mul(a1,b0),f.shr(w0,f.c(32)));w1=f.add(f.band(t,f.c(0xffffffff)),f.mul(a0,b1))
 f.ret(f.add(f.add(f.mul(a1,b1),f.shr(t,f.c(32))),f.shr(w1,f.c(32))));parts.append(f.end())
 f=F('_jnf_muladdhi',['u64','u64','u64']);a,b,c=f.p;hi=f.call('_jnf_mulhi',[a,b]);low=f.mul(a,b);total=f.add(low,c)
 f.ret(f.add(hi,f.bit(f.cmp('lt',total,low))));parts.append(f.end())
 f=F('_jnf_pow10',['u64','u64']);index,part=f.p
 m=f.call('_jnf_minor',[f.rem(f.add(index,f.c(10)),f.c(28))]);major=f.div(f.add(index,f.c(10)),f.c(28))
 hi=f.call('_jnf_major_hi',[major]);lo=f.call('_jnf_major_lo',[major]);h1=f.call('_jnf_mulhi',[lo,m])
 c0=f.mul(lo,m);c1=f.add(h1,f.mul(hi,m));c2=f.add(f.bit(f.cmp('lt',c1,h1)),f.call('_jnf_mulhi',[hi,m]))
 direct=f.cmp('ne',f.shr(c2,f.c(63)),f.c(0));rh=f.sel(direct,c2,f.bor(f.shl(c2,f.c(1)),f.shr(c1,f.c(63))))
 rl=f.sel(direct,c1,f.bor(f.shl(c1,f.c(1)),f.shr(c0,f.c(63))))
 fix=f.band(f.shr(f.call('_jnf_fixups',[f.shr(index,f.c(5))]),f.band(index,f.c(31))),f.c(1));rl=f.sub(rl,fix)
 f.ret(f.sel(f.cmp('eq',part,f.c(0)),rh,rl));parts.append(f.end())
 f=F('_jnf_floor_pow2',['i64','u64'],'i64');value,shift=f.p;neg=f.cmp('lt',value,f.c(0,'i64'))
 magnitude=f.sel(neg,f.sub(f.c(-1,'i64'),value,'i64'),value,'i64');quot=f.cast(f.shr(f.cast(magnitude,'u64'),shift),'i64')
 f.ret(f.sel(neg,f.sub(f.c(-1,'i64'),quot,'i64'),quot,'i64'));parts.append(f.end())
 f=F('_jnf_store64',['mutbuf','u64','u64']);w,at,value=f.p
 for i in range(8):f.op('buffer.store',[w,f.cast(f.add(at,f.c(i)),'usize'),f.cast(f.shr(value,f.c(8*i)),'u8')])
 f.ret(f.c(0));parts.append(f.end())
 f=F('_jnf_get64',['mutbuf','u64']);w,at=f.p;value=f.c(0)
 for i in range(8):value=f.bor(value,f.shl(f.cast(f.op('buffer.load',[w,f.cast(f.add(at,f.c(i)),'usize')],'u8'),'u64'),f.c(8*i)))
 f.ret(value);parts.append(f.end())
 f=F('_jnf_decimal',['u64','mutbuf']);raw,w=f.p
 exp=f.band(f.shr(raw,f.c(52)),f.c(2047));fraction=f.band(raw,f.c((1<<52)-1));subnormal=f.cmp('eq',exp,f.c(0))
 regular=f.either(f.cmp('ne',fraction,f.c(0)),subnormal);sig=f.sel(subnormal,fraction,f.bor(fraction,f.c(1<<52)))
 be=f.sub(f.cast(f.sel(subnormal,f.c(1),exp),'i64'),f.c(1075,'i64'),'i64')
 de=f.call('_jnf_floor_pow2',[f.sub(f.mul(be,f.c(315653,'i64'),'i64'),f.sel(regular,f.c(0,'i64'),f.c(131072,'i64'),'i64'),'i64'),f.c(20)],'i64')
 shift=f.cast(f.add(f.add(be,f.call('_jnf_floor_pow2',[f.mul(f.sub(f.c(0,'i64'),f.add(de,f.c(1,'i64'),'i64'),'i64'),f.c(217707,'i64'),'i64'),f.c(16)],'i64'),'i64'),f.c(7,'i64'),'i64'),'u64')
 index=f.cast(f.sub(f.c(292,'i64'),de,'i64'),'u64');ph=f.call('_jnf_pow10',[index,f.c(0)]);pl=f.call('_jnf_pow10',[index,f.c(1)])
 x=f.shl(sig,shift);low0=f.mul(ph,x);low=f.add(low0,f.call('_jnf_mulhi',[pl,x]));hi=f.add(f.call('_jnf_mulhi',[ph,x]),f.bit(f.cmp('lt',low,low0)))
 integral=f.shr(hi,f.c(6));frac=f.bor(f.shl(hi,f.c(58)),f.shr(low,f.c(6)))
 half=f.add(f.shr(ph,f.sub(f.c(7),shift)),f.sel(regular,f.sub(f.c(1),f.band(sig,f.c(1))),f.c(0)))
 up=f.cmp('lt',f.add(frac,half),frac);down=f.cmp('gt',f.sel(regular,half,f.shr(half,f.c(1))),frac);integral=f.add(integral,f.bit(up))
 digit=f.call('_jnf_muladdhi',[frac,f.c(10),f.sel(regular,f.c((1<<63)+6),f.c((1<<63)-1))])
 digit=f.sel(f.both(regular,f.cmp('eq',frac,f.c(1<<62))),f.c(2),digit)
 lower=f.call('_jnf_muladdhi',[f.sub(frac,f.shr(half,f.c(1))),f.c(10),f.c(MAX)])
 digit=f.sel(regular,digit,f.sel(f.cmp('lt',digit,lower),lower,digit))
 number=f.add(f.mul(integral,f.c(10)),f.sel(f.either(up,down),f.c(0),digit))
 f.j('trim',w,number,de)
 w,number,de=f.block('trim',['mutbuf','u64','i64']);zero=f.cmp('eq',f.rem(number,f.c(10)),f.c(0));f.br(zero,'reduce',[w,number,de],'store',[w,number,de])
 w,number,de=f.block('reduce',['mutbuf','u64','i64']);f.j('trim',w,f.div(number,f.c(10)),f.add(de,f.c(1,'i64'),'i64'))
 w,number,de=f.block('store',['mutbuf','u64','i64']);store64(f,w,0,number);store64(f,w,8,f.cast(de,'u64'));f.ret(f.c(0));parts.append(f.end())
 f=F('_jnf_put',['mutbuf','u64','u64']);w,p,b=f.p;f.op('buffer.store',[w,f.cast(f.add(p,f.c(40)),'usize'),f.cast(b,'u8')]);f.ret(f.add(p,f.c(1)));parts.append(f.end())
 f=F('_jnf_reverse',['mutbuf','u64']);w,n=f.p;f.j('loop',w,n,f.c(0))
 w,n,count=f.block('loop',['mutbuf','u64','u64']);f.op('buffer.store',[w,f.cast(f.add(count,f.c(16)),'usize'),f.cast(f.add(f.rem(n,f.c(10)),f.c(48)),'u8')]);n=f.div(n,f.c(10));count=f.add(count,f.c(1))
 f.br(f.cmp('ne',n,f.c(0)),'loop',[w,n,count],'done',[count]);count,=f.block('done',['u64']);f.ret(count);parts.append(f.end())
 f=F('_jnf_digits',['mutbuf','u64','u64','u64','u64']);f.j('loop',*f.p)
 w,p,start,stop,count=f.block('loop',['mutbuf','u64','u64','u64','u64']);f.br(f.cmp('lt',start,stop),'write',[w,p,start,stop,count],'done',[p])
 w,p,start,stop,count=f.block('write',['mutbuf','u64','u64','u64','u64']);at=f.add(f.c(16),f.sub(f.sub(count,f.c(1)),start));byte=f.cast(f.op('buffer.load',[w,f.cast(at,'usize')],'u8'),'u64');p=put(f,w,p,byte);f.j('loop',w,p,f.add(start,f.c(1)),stop,count)
 p,=f.block('done',['u64']);f.ret(p);parts.append(f.end())
 f=F('_jnf_zeroes',['mutbuf','u64','u64']);f.j('loop',*f.p)
 w,p,n=f.block('loop',['mutbuf','u64','u64']);f.br(f.cmp('ne',n,f.c(0)),'write',[w,p,n],'done',[p])
 w,p,n=f.block('write',['mutbuf','u64','u64']);f.j('loop',w,put(f,w,p,f.c(48)),f.sub(n,f.c(1)))
 p,=f.block('done',['u64']);f.ret(p);parts.append(f.end())
 f=F('_jnf_unsigned',['mutbuf','u64','u64']);w,value,pos=f.p;count=f.call('_jnf_reverse',[w,value]);f.ret(copydigits(f,w,pos,f.c(0),count,count));parts.append(f.end())
 f=F('_jnf_float',['u64','mutbuf']);raw,w=f.p;exp=f.band(f.shr(raw,f.c(52)),f.c(2047));f.br(f.cmp('eq',exp,f.c(2047)),'null',[w],'finite',[raw,w])
 w,=f.block('null',['mutbuf']);f.ret(literal(f,w,f.c(0),'null'))
 raw,w=f.block('finite',['u64','mutbuf']);sign=f.shr(raw,f.c(63));put(f,w,f.c(0),f.c(45));f.br(f.cmp('eq',f.band(raw,f.c((1<<63)-1)),f.c(0)),'zero',[w,sign],'nonzero',[raw,w,sign])
 w,pos=f.block('zero',['mutbuf','u64']);f.ret(literal(f,w,pos,'0.0'))
 raw,w,pos=f.block('nonzero',['u64','mutbuf','u64']);f.call('_jnf_decimal',[raw,w]);n=get64(f,w,0);k=f.cast(get64(f,w,8),'i64');count=f.call('_jnf_reverse',[w,n]);e=f.sub(f.add(k,f.cast(count,'i64'),'i64'),f.c(1,'i64'),'i64')
 fixed=f.both(f.cmp('ge',e,f.c(-5,'i64')),f.cmp('le',e,f.c(15,'i64')));f.br(fixed,'fixed',[w,pos,count,e],'scientific',[w,pos,count,e])
 w,pos,count,e=f.block('fixed',['mutbuf','u64','u64','i64']);f.br(f.cmp('ge',e,f.sub(f.cast(count,'i64'),f.c(1,'i64'),'i64')),'integral',[w,pos,count,e],'fraction',[w,pos,count,e])
 w,pos,count,e=f.block('integral',['mutbuf','u64','u64','i64']);pos=copydigits(f,w,pos,f.c(0),count,count);zeros=f.sub(f.add(f.cast(e,'u64'),f.c(1)),count);pos=f.call('_jnf_zeroes',[w,pos,zeros]);f.ret(literal(f,w,pos,'.0'))
 w,pos,count,e=f.block('fraction',['mutbuf','u64','u64','i64']);f.br(f.cmp('ge',e,f.c(0,'i64')),'middle',[w,pos,count,e],'leading',[w,pos,count,e])
 w,pos,count,e=f.block('middle',['mutbuf','u64','u64','i64']);cut=f.add(f.cast(e,'u64'),f.c(1));pos=copydigits(f,w,pos,f.c(0),cut,count);pos=put(f,w,pos,f.c(46));f.ret(copydigits(f,w,pos,cut,count,count))
 w,pos,count,e=f.block('leading',['mutbuf','u64','u64','i64']);pos=literal(f,w,pos,'0.');zeros=f.cast(f.sub(f.c(-1,'i64'),e,'i64'),'u64');pos=f.call('_jnf_zeroes',[w,pos,zeros]);f.ret(copydigits(f,w,pos,f.c(0),count,count))
 w,pos,count,e=f.block('scientific',['mutbuf','u64','u64','i64']);pos=copydigits(f,w,pos,f.c(0),f.c(1),count);f.br(f.cmp('gt',count,f.c(1)),'point',[w,pos,count,e],'exponent',[w,pos,e])
 w,pos,count,e=f.block('point',['mutbuf','u64','u64','i64']);pos=put(f,w,pos,f.c(46));pos=copydigits(f,w,pos,f.c(1),count,count);f.j('exponent',w,pos,e)
 w,pos,e=f.block('exponent',['mutbuf','u64','i64']);pos=put(f,w,pos,f.c(101));positive=f.cmp('ge',e,f.c(0,'i64'));pos=put(f,w,pos,f.sel(positive,f.c(43),f.c(45)));magnitude=f.cast(f.sel(positive,e,f.sub(f.c(0,'i64'),e,'i64'),'i64'),'u64');f.ret(f.call('_jnf_unsigned',[w,magnitude,pos]));parts.append(f.end())
 f=F('_jnf_integer',['u64','u32','mutbuf']);raw,tag,w=f.p;negative=f.cmp('eq',tag,f.c(2,'u32'));put(f,w,f.c(0),f.c(45));magnitude=f.sel(negative,f.sub(f.c(0),raw),raw);f.ret(f.call('_jnf_unsigned',[w,magnitude,f.bit(negative)]));parts.append(f.end())
 for primitive in (False,True):
  for size in (False,True):
   types=(['u64'] if primitive else ['u32','u64'])+([] if size else ['mutbuf'])
   name='pc_json_'+('f64' if primitive else 'number')+'_format'+('_size' if size else '')
   f=F(name,types,'u32',alloc=True);args=f.p;raw=args[0] if primitive else args[1]
   if not primitive:
    tag=args[0];valid=f.both(f.cmp('ge',tag,f.c(1,'u32')),f.cmp('le',tag,f.c(3,'u32')));f.br(valid,'representation',args,'return',[f.c(BAD_TAG,'u32')])
    args=f.block('representation',types);tag,raw=args[:2]
    signed_bad=f.both(f.cmp('eq',tag,f.c(2,'u32')),f.cmp('eq',f.shr(raw,f.c(63)),f.c(0)))
    float_bad=f.both(f.cmp('eq',tag,f.c(3,'u32')),f.cmp('eq',f.band(f.shr(raw,f.c(52)),f.c(2047)),f.c(2047)))
    f.br(f.either(signed_bad,float_bad),'return',[f.c(BAD_VALUE,'u32')],'allocate',args)
   else:f.j('allocate',*args)
   args=f.block('allocate',types);owner,ok=f.var(),f.var();f.lines.append('  '+owner+':buffer,'+ok+':bool = buffer.try_new('+f.c(64,'usize')+')');f.br(ok,'render',args+[owner],'allocation',[owner])
   values=f.block('render',types+['buffer']);args,owner=values[:-1],values[-1];raw=args[0] if primitive else args[1]
   if primitive:
    q=f.op('borrow.mut',[owner],'mutbuf');length=f.call('_jnf_float',[raw,q]);f.op('loan.end',[q]);f.j('rendered',*args,owner,length)
   else:
    tag=args[0];f.br(f.cmp('eq',tag,f.c(3,'u32')),'float',args+[owner],'integer',args+[owner])
    for block,callee in [('float','_jnf_float'),('integer','_jnf_integer')]:
     values=f.block(block,types+['buffer']);args,owner=values[:-1],values[-1];tag,raw=args[:2];q=f.op('borrow.mut',[owner],'mutbuf');length=f.call(callee,[raw,q] if block=='float' else [raw,tag,q]);f.op('loan.end',[q]);f.j('rendered',*args,owner,length)
   values=f.block('rendered',types+['buffer','u64']);args,owner,length=values[:-2],values[-2],values[-1]
   if size:clear(f,owner);f.ret(f.cast(length,'u32'))
   else:
    out=args[-1];capacity=f.cast(f.op('buffer.len',[out],'usize'),'u64');f.br(f.cmp('ge',capacity,length),'copy',[out,owner,length],'small',[owner])
    out,owner,length=f.block('copy',['mutbuf','buffer','u64']);q=f.op('borrow.read',[owner],'readbuf');f.j('loop',out,owner,q,length,f.c(0))
    out,owner,q,length,at=f.block('loop',['mutbuf','buffer','readbuf','u64','u64']);f.br(f.cmp('lt',at,length),'byte',[out,owner,q,length,at],'done',[owner,q,length])
    out,owner,q,length,at=f.block('byte',['mutbuf','buffer','readbuf','u64','u64']);byte=f.op('buffer.load',[q,f.cast(f.add(at,f.c(40)),'usize')],'u8');f.op('buffer.store',[out,f.cast(at,'usize'),byte]);f.j('loop',out,owner,q,length,f.add(at,f.c(1)))
    owner,q,length=f.block('done',['buffer','readbuf','u64']);f.op('loan.end',[q]);clear(f,owner);f.ret(f.cast(length,'u32'))
    owner,=f.block('small',['buffer']);clear(f,owner);f.ret(f.c(SMALL,'u32'))
   owner,=f.block('allocation',['buffer']);clear(f,owner);f.ret(f.c(ALLOC,'u32'))
   if not primitive:
    result,=f.block('return',['u32']);f.ret(result)
   parts.append(f.end())
 return '\n'.join(parts)
def main():
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('--check',action='store_true');a=p.parse_args()
 abi={'schema':'pipecat.hia.abi.v1','borrowed_exports':[{'name':n,'max_extent':1<<20} for n in ['pc_json_number_format','pc_json_f64_format']]}
 for path,text in [(HERE/'json_number_format.hia',render()),(HERE/'json_number_format.abi.json',json.dumps(abi,indent=2)+'\n')]:
  if a.check:
   if not path.is_file() or path.read_text()!=text:raise SystemExit('generated source differs: '+str(path))
  else:path.write_text(text)
if __name__=='__main__':main()
