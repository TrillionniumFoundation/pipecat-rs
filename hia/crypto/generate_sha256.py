#!/usr/bin/env python3
"""Expand SHA-256's 64 integer rounds into explicit HIA Core v8.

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

IV=(0x6a09e667,0xbb67ae85,0x3c6ef372,0xa54ff53a,
    0x510e527f,0x9b05688c,0x1f83d9ab,0x5be0cd19)
K=(
0x428a2f98,0x71374491,0xb5c0fbcf,0xe9b5dba5,0x3956c25b,0x59f111f1,0x923f82a4,0xab1c5ed5,
0xd807aa98,0x12835b01,0x243185be,0x550c7dc3,0x72be5d74,0x80deb1fe,0x9bdc06a7,0xc19bf174,
0xe49b69c1,0xefbe4786,0x0fc19dc6,0x240ca1cc,0x2de92c6f,0x4a7484aa,0x5cb0a9dc,0x76f988da,
0x983e5152,0xa831c66d,0xb00327c8,0xbf597fc7,0xc6e00bf3,0xd5a79147,0x06ca6351,0x14292967,
0x27b70a85,0x2e1b2138,0x4d2c6dfc,0x53380d13,0x650a7354,0x766a0abb,0x81c2c92e,0x92722c85,
0xa2bfe8a1,0xa81a664b,0xc24b8b70,0xc76c51a3,0xd192e819,0xd6990624,0xf40e3585,0x106aa070,
0x19a4c116,0x1e376c08,0x2748774c,0x34b0bcb5,0x391c0cb3,0x4ed8aa4a,0x5b9cca4f,0x682e6ff3,
0x748f82ee,0x78a5636f,0x84c87814,0x8cc70208,0x90befffa,0xa4506ceb,0xbef9a3f7,0xc67178f2)

def rotr(f,x,n):
    a=f.op('int.shr.checked',[x,f.c(n)],'u32')
    b=f.op('int.shl.checked',[x,f.c(32-n)],'u32')
    return f.op('bit.or',[a,b],'u32')

def xor(f,*xs):
    v=xs[0]
    for x in xs[1:]:v=f.op('bit.xor',[v,x],'u32')
    return v

def plus(f,*xs):
    v=xs[0]
    for x in xs[1:]:v=f.add(v,x)
    return v

def big0(f,x):return xor(f,rotr(f,x,2),rotr(f,x,13),rotr(f,x,22))
def big1(f,x):return xor(f,rotr(f,x,6),rotr(f,x,11),rotr(f,x,25))
def small0(f,x):return xor(f,rotr(f,x,7),rotr(f,x,18),f.op('int.shr.checked',[x,f.c(3)],'u32'))
def small1(f,x):return xor(f,rotr(f,x,17),rotr(f,x,19),f.op('int.shr.checked',[x,f.c(10)],'u32'))
def get(f,s,p):return f.call('_sha256_get_be',[s,f.c(p,'usize')],'u32')
def put(f,s,p,v):f.call('_sha256_put_be',[s,f.c(p,'usize'),v])
def fill(f,s,p,n):f.op('buffer.fill_range',[s,f.c(p,'usize'),f.c(n,'usize'),f.c(0,'u8')])

def render():
    parts=['hia-asm.v1 hepta.hia.program.v8 pipecat_sha256\n']
    f=F('_sha256_get_be',['readbuf','usize'],'u32');s,p=f.p;word=f.c(0)
    for i in range(4):
        b=f.op('buffer.load',[s,f.add(p,f.c(i,'usize'),'usize')],'u8')
        v=f.cast(b,'u32')
        if i<3:v=f.op('int.shl.checked',[v,f.c((3-i)*8)],'u32')
        word=f.op('bit.or',[word,v],'u32')
    f.ret(word);parts.append(f.end())

    f=F('_sha256_put_be',['mutbuf','usize','u32'],'');s,p,v=f.p
    for i in range(4):
        b=v if i==3 else f.op('int.shr.checked',[v,f.c((3-i)*8)],'u32')
        f.op('buffer.store',[s,f.add(p,f.c(i,'usize'),'usize'),f.cast(b,'u8')])
    f.ret();parts.append(f.end())

    f=F('_sha256_init',['mutbuf'],'');s,=f.p
    for i,v in enumerate(IV):put(f,s,i*4,f.c(v))
    f.ret();parts.append(f.end())

    f=F('_sha256_compress',['mutbuf'],'');s,=f.p
    read=f.op('borrow.read',[s],'readbuf')
    original=[get(f,read,i*4) for i in range(8)]
    f.op('loan.end',[read]);a,b,c,d,e,gf,g,h=original
    for t,k in enumerate(K):
        read=f.op('borrow.read',[s],'readbuf')
        if t<16:w=get(f,read,32+4*t);f.op('loan.end',[read])
        else:
            w2,w7,w15,w16=[get(f,read,32+4*(j%16)) for j in (t-2,t-7,t-15,t-16)]
            f.op('loan.end',[read])
            w=plus(f,small1(f,w2),w7,small0(f,w15),w16)
            put(f,s,32+4*(t%16),w)
        ch=xor(f,f.op('bit.and',[e,gf],'u32'),
                   f.op('bit.and',[f.op('bit.not',[e],'u32'),g],'u32'))
        maj=xor(f,f.op('bit.and',[a,b],'u32'),f.op('bit.and',[a,c],'u32'),f.op('bit.and',[b,c],'u32'))
        t1=plus(f,h,big1(f,e),ch,f.c(k),w)
        t2=plus(f,big0(f,a),maj)
        a,b,c,d,e,gf,g,h=plus(f,t1,t2),a,b,c,plus(f,d,t1),e,gf,g
    for i,(old,new) in enumerate(zip(original,(a,b,c,d,e,gf,g,h))):
        put(f,s,4*i,plus(f,old,new))
    f.ret();parts.append(f.end())

    f=F('_sha256_bit_length',['mutbuf','u64'],'');s,bits=f.p
    for i in range(8):
        b=bits if i==7 else f.op('int.shr.checked',[bits,f.c((7-i)*8,'u64')],'u64')
        f.op('buffer.store',[s,f.c(88+i,'usize'),f.cast(b,'u8')])
    f.ret();parts.append(f.end())

    # Continue an initialized state after a complete-block prefix.
    f=F('_sha256_finish',['readbuf','mutbuf','u64'],'');src,s,prefix=f.p
    n=f.op('buffer.len',[src],'usize')
    bits=f.mul(f.add(f.cast(n,'u64'),prefix,'u64'),f.c(8,'u64'),'u64')
    f.j('loop',src,s,f.c(0,'usize'),bits)
    src,s,i,bits=f.block('loop',['readbuf','mutbuf','usize','u64'])
    remaining=f.sub(f.op('buffer.len',[src],'usize'),i,'usize')
    f.br(f.cmp('ge',remaining,f.c(64,'usize')),'full',[src,s,i,bits],'tail',[src,s,i,bits,remaining])
    src,s,i,bits=f.block('full',['readbuf','mutbuf','usize','u64'])
    f.op('buffer.copy_range',[s,src,f.c(32,'usize'),i,f.c(64,'usize')])
    f.call('_sha256_compress',[s])
    f.j('loop',src,s,f.add(i,f.c(64,'usize'),'usize'),bits)
    src,s,i,bits,n=f.block('tail',['readbuf','mutbuf','usize','u64','usize'])
    fill(f,s,32,64);f.op('buffer.copy_range',[s,src,f.c(32,'usize'),i,n])
    f.op('buffer.store',[s,f.add(f.c(32,'usize'),n,'usize'),f.c(128,'u8')])
    f.br(f.cmp('le',n,f.c(55,'usize')),'last',[s,bits],'extra',[s,bits])
    s,bits=f.block('extra',['mutbuf','u64'])
    f.call('_sha256_compress',[s]);fill(f,s,32,64);f.j('last',s,bits)
    s,bits=f.block('last',['mutbuf','u64'])
    f.call('_sha256_bit_length',[s,bits]);f.call('_sha256_compress',[s]);f.ret()
    parts.append(f.end())

    f=F('_sha256_key_pad',['mutbuf','u8'],'');s,pad=f.p
    f.j('loop',s,pad,f.c(0,'usize'))
    s,pad,i=f.block('loop',['mutbuf','u8','usize'])
    f.br(f.cmp('lt',i,f.c(64,'usize')),'byte',[s,pad,i],'done',[])
    s,pad,i=f.block('byte',['mutbuf','u8','usize'])
    b=f.op('buffer.load',[s,f.add(f.c(96,'usize'),i,'usize')],'u8')
    f.op('buffer.store',[s,f.add(f.c(32,'usize'),i,'usize'),f.op('bit.xor',[b,pad],'u8')])
    f.j('loop',s,pad,f.add(i,f.c(1,'usize'),'usize'))
    f.block('done');f.ret();parts.append(f.end())

    for name,size in [('pc_sha256_scratch_bytes',96),('pc_hmac_sha256_scratch_bytes',192)]:
        f=F(name,[],'u32');f.ret(f.c(size));parts.append(f.end())

    f=F('pc_sha256',['readbuf','mutbuf','mutbuf'],'u32');src,out,s=f.p
    ok=f.AND(f.cmp('ge',f.op('buffer.len',[out],'usize'),f.c(32,'usize')),
             f.cmp('ge',f.op('buffer.len',[s],'usize'),f.c(96,'usize')))
    f.br(ok,'hash',[src,out,s],'short',[])
    src,out,s=f.block('hash',['readbuf','mutbuf','mutbuf'])
    f.call('_sha256_init',[s]);f.call('_sha256_finish',[src,s,f.c(0,'u64')])
    read=f.op('borrow.read',[s],'readbuf')
    f.op('buffer.copy_range',[out,read,f.c(0,'usize'),f.c(0,'usize'),f.c(32,'usize')]);f.op('loan.end',[read])
    fill(f,s,0,96);f.ret(f.c(0));f.block('short');f.ret(f.c(0x80000001))
    parts.append(f.end())

    f=F('pc_hmac_sha256',['readbuf','readbuf','mutbuf','mutbuf'],'u32');key,src,out,s=f.p
    ok=f.AND(f.cmp('ge',f.op('buffer.len',[out],'usize'),f.c(32,'usize')),
             f.cmp('ge',f.op('buffer.len',[s],'usize'),f.c(192,'usize')))
    f.br(ok,'key',[key,src,out,s],'short',[])
    key,src,out,s=f.block('key',['readbuf','readbuf','mutbuf','mutbuf'])
    fill(f,s,0,192);n=f.op('buffer.len',[key],'usize')
    f.br(f.cmp('le',n,f.c(64,'usize')),'short_key',[key,src,out,s,n],'long_key',[key,src,out,s])
    key,src,out,s,n=f.block('short_key',['readbuf','readbuf','mutbuf','mutbuf','usize'])
    f.op('buffer.copy_range',[s,key,f.c(96,'usize'),f.c(0,'usize'),n])
    f.j('inner',src,out,s)
    key,src,out,s=f.block('long_key',['readbuf','readbuf','mutbuf','mutbuf'])
    f.call('_sha256_init',[s]);f.call('_sha256_finish',[key,s,f.c(0,'u64')])
    f.op('buffer.move_within',[s,f.c(96,'usize'),f.c(0,'usize'),f.c(32,'usize')])
    f.j('inner',src,out,s)
    src,out,s=f.block('inner',['readbuf','mutbuf','mutbuf'])
    f.call('_sha256_init',[s]);f.call('_sha256_key_pad',[s,f.c(54,'u8')])
    f.call('_sha256_compress',[s]);f.call('_sha256_finish',[src,s,f.c(64,'u64')])
    f.op('buffer.move_within',[s,f.c(160,'usize'),f.c(0,'usize'),f.c(32,'usize')])
    f.call('_sha256_init',[s]);f.call('_sha256_key_pad',[s,f.c(92,'u8')]);f.call('_sha256_compress',[s])
    fill(f,s,32,64)
    f.op('buffer.move_within',[s,f.c(32,'usize'),f.c(160,'usize'),f.c(32,'usize')])
    f.op('buffer.store',[s,f.c(64,'usize'),f.c(128,'u8')])
    f.call('_sha256_bit_length',[s,f.c(768,'u64')]);f.call('_sha256_compress',[s])
    read=f.op('borrow.read',[s],'readbuf')
    f.op('buffer.copy_range',[out,read,f.c(0,'usize'),f.c(0,'usize'),f.c(32,'usize')]);f.op('loan.end',[read])
    fill(f,s,0,192);f.ret(f.c(0));f.block('short');f.ret(f.c(0x80000001))
    parts.append(f.end())
    source='\n'.join(parts)
    abi={'schema':'pipecat.hia.abi.v1',
         'expected_exports':['pc_sha256_scratch_bytes','pc_hmac_sha256_scratch_bytes','pc_sha256','pc_hmac_sha256'],
         'borrowed_exports':[{'name':name,'max_extent':1048576} for name in ['pc_sha256','pc_hmac_sha256']]}
    return source,json.dumps(abi,indent=2)+'\n'

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--check',action='store_true')
    args=parser.parse_args()
    source,abi=render()
    root=Path(__file__).resolve().parent
    for path,text in ((root/'sha256.hia',source),(root/'sha256.abi.json',abi)):
        if args.check:
            if not path.is_file() or path.read_text()!=text:raise SystemExit('generated file differs: '+str(path))
        else:path.write_text(text)
    print(json.dumps({'status':'PASS','lines':len(source.splitlines()),'source_bytes':len(source.encode()),'check':args.check}))
if __name__=='__main__':main()
