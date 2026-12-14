"""Deterministic raw IEEE and complete-integer formatting qualification inputs."""
import hashlib,json,math,struct
SIGN=1<<63
MASK=(1<<64)-1
def raw(x):return int.from_bytes(struct.pack('<d',x),'little')
def groups():
 yield 'special',[(t,b) for t in (0,3) for b in [0,SIGN,0x7ff0000000000000,0xfff0000000000000,0x7ff0000000000001,0x7ff8000000000000,0xfff8000000000001,0x7fffffffffffffff,1,SIGN|1,0x7fefffffffffffff,0xffefffffffffffff]]
 mantissas=[0,1,2,3,7,31,(1<<26)-1,1<<26,(1<<51)-1,1<<51,(1<<51)+1,(1<<52)-3,(1<<52)-2,(1<<52)-1]
 yield 'all_exponents',[(0,(s<<63)|(e<<52)|m) for e in range(2048) for m in mantissas for s in (0,1)]
 yield 'small_subnormals',[(0,m|(s<<63)) for m in range(1,16385) for s in (0,1)]
 decimal=[]
 for e in range(-324,309):
  try:b=raw(float('1e'+str(e)))
  except OverflowError:continue
  for d in range(-16,17):
   if 0<b+d<0x7ff0000000000000:
    for s in (0,1):decimal.append((0,(b+d)|(s<<63)))
 yield 'decimal_boundaries',decimal
 directed=[0.1,0.2,0.3,1.0,1.5,2.5,1e-5,1e-6,1e15,1e16,2.2250738585072012e-308,2.2250738585072014e-308,1.7976931348623157e308,5.0507837461e-27,5.050783746100001e-27,1.2345678901234567,1.0000000000000002]
 yield 'directed',[(t,raw(x)|(s<<63)) for x in directed for t in (0,3) for s in (0,1)]
 # Fixed xorshift64* specification, independent of a Python random version.
 state=0x18f7af23cd42e919;random=[]
 for i in range(131072):
  state^=state>>12;state^=(state<<25)&MASK;state^=state>>27;state&=MASK;b=state*2685821657736338717&MASK
  random.append((0,b));random.append((3,b))
 yield 'raw_random',random
 integers=[0,1,2,9,10,11,99,100,101,SIGN-1,SIGN,SIGN+1,MASK]
 for e in range(20):
  for d in (-1,0,1):
   n=10**e+d
   if 0<=n<=MASK:integers.append(n)
 for i in range(4096):
  state^=state>>12;state^=(state<<25)&MASK;state^=state>>27;state&=MASK;integers.append(state*2685821657736338717&MASK)
 yield 'integers',[(t,b) for b in integers for t in (1,2)]
 yield 'bad_tags',[(t,b) for t in (4,5,0xffffffff) for b in (0,SIGN,MASK)]
def input_digest(rows):
 h=hashlib.sha256()
 for tag,bits in rows:h.update(struct.pack('<IQ',tag,bits))
 return h.hexdigest()
def output_update(h,status,data):h.update(struct.pack('<II',status,len(data))+data)
