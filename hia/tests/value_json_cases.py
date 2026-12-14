"""Deterministic typed-Value serialization inputs; no expected serializer output."""
from __future__ import annotations
import hashlib,math,random,struct
from value_forest_fixture import Forest,MAX
def item(label,*values,subtrees=False):
 f=Forest();roots=[f.add(v) for v in values];nodes,pool=f.wire()
 indexes=sorted(set(roots+([i for i in range(len(f.rows)) if i%max(1,len(f.rows)//7)==0] if subtrees else [])))
 return label,nodes,pool,indexes
def groups():
 simple=[None,False,True,0,1,-1,(1<<64)-1,-(1<<63),0.0,-0.0,1.0,-1.0,1e-6,1e-5,1e15,1e16,1e23,5e-324,1.7976931348623157e308,
  "",'"\\/\b\t\n\f\r\x00\x1f',"\u2028\u2029","\x7f\x80\u07ff\u0800\ud7ff\ue000\uffff\U00010000\U0010ffff","é中😀",[],{},[None,[],{},[False]],
  {"":True,"A":[1,-2,0.0],"é":{"中":"😀"}},{"\ue000":1,"\U00010000":2,"\uffff":3}]
 yield "directed",[item("v"+str(i),v,subtrees=True) for i,v in enumerate(simple)]+[item("forest",*simple,subtrees=True)]
 yield "escapes",[item("c"+str(i),{chr(i):"A"+chr(i)+"B"},subtrees=True) for i in range(128)]+[item("repeat",''.join(map(chr,range(32)))*19)]
 rng=random.Random(0x56414c55454a534f)
 floating=[]
 for i in range(4096):
  raw=rng.getrandbits(64)
  if (raw>>52)&2047==2047:raw^=1<<52
  value=struct.unpack("<d",struct.pack("<Q",raw))[0]
  floating.append(item("f"+str(i),{"number":value,"paired":[value,-value]},subtrees=i%17==0))
 yield "numbers",floating
 def value(depth=0):
  kind=rng.randrange(8 if depth<5 else 6)
  if kind==0:return None
  if kind==1:return bool(rng.randrange(2))
  if kind==2:return rng.randrange(-(1<<63),1<<64)
  if kind==3:
   raw=rng.getrandbits(64)
   if (raw>>52)&2047==2047:raw^=1<<52
   return struct.unpack("<d",struct.pack("<Q",raw))[0]
  if kind==4:return ''.join(rng.choice('abc"\\/\x00\b\t\n\r\x1f\u2028é中😀') for _ in range(rng.randrange(20)))
  if kind==5:return []
  if kind==6:return [value(depth+1) for _ in range(rng.randrange(7))]
  return {str(i)+rng.choice('a"\x00é中😀'):value(depth+1) for i in range(rng.randrange(7))}
 yield "nested",[item("n"+str(i),*[value() for _ in range(rng.randrange(1,5))],subtrees=True) for i in range(768)]
 wide={chr(0x1000+i):[i,-i,"x"] for i in range(1024)}
 yield "boundaries",[item("exact-output","x"*(MAX-2)),item("over-output","x"*(MAX-1)),
  item("escaped-over","\x00"*(MAX//6+1)),item("wide",wide,subtrees=True),
  item("wide-array",[None]*21844,subtrees=True),
  item("utf8-escapes",{chr(i):''.join(chr(j) for j in range(32)) for i in range(1,32)},subtrees=True)]
def observations(rows):
 for label,nodes,pool,indexes in rows:
  for index in indexes:yield label,nodes,pool,index
def input_digest(rows):
 h=hashlib.sha256()
 for label,nodes,pool,index in observations(rows):
  h.update(struct.pack("<3Q",len(nodes),len(pool),index));h.update(nodes);h.update(pool)
 return h.hexdigest()
def output_update(h,result,data):
 h.update(struct.pack("<2Q",result,len(data)));h.update(data)
