"""Test-only construction and independent stack validation of typed Value forests."""
from __future__ import annotations
import math,struct
ROW=48
NONE=0xffffffff
MAX=1<<20
class Pool:
 def __init__(self):self.data=bytearray();self.memo={}
 def add(self,value):
  raw=value.encode("utf-8") if isinstance(value,str) else bytes(value)
  if not raw:return 0,0
  if raw not in self.memo:
   self.memo[raw]=(len(self.data),len(raw));self.data.extend(raw)
  return self.memo[raw]
class Forest:
 def __init__(self,pool=None):self.pool=pool if pool is not None else Pool();self.rows=[]
 def add(self,value,parent=NONE,key=None):
  i=len(self.rows);r=[0,parent,0,0,0,0,0,0,0,0];self.rows.append(r)
  if key is not None:r[6:8]=self.pool.add(key)
  if value is None:r[0]=0
  elif isinstance(value,bool):r[0]=1;r[8]=int(value)
  elif isinstance(value,int):
   assert -(1<<63)<=value<(1<<64)
   r[0]=2 if value>=0 else 3;r[8]=value&((1<<64)-1)
  elif isinstance(value,float):
   assert math.isfinite(value)
   r[0]=4;r[8]=struct.unpack("<Q",struct.pack("<d",value))[0]
  elif isinstance(value,str):r[0]=5;r[4:6]=self.pool.add(value)
  elif isinstance(value,list):
   r[0]=6;r[3]=len(value)
   for child in value:self.add(child,i)
  elif isinstance(value,dict):
   r[0]=7;r[3]=len(value)
   for k in sorted(value,key=lambda x:x.encode("utf-8")):self.add(value[k],i,k)
  else:raise TypeError(type(value))
  r[2]=len(self.rows)
  return i
 def wire(self):return b"".join(struct.pack("<8I2Q",*r) for r in self.rows),bytes(self.pool.data)
def mutate(nodes,index,field,value):
 rows=[list(struct.unpack("<8I2Q",nodes[i:i+ROW])) for i in range(0,len(nodes),ROW)]
 rows[index][field]=value
 return b"".join(struct.pack("<8I2Q",*r) for r in rows)
def reference(nodes,pool):
 if len(nodes)>MAX or len(pool)>MAX or len(nodes)%ROW:return False
 rows=[struct.unpack("<8I2Q",nodes[i:i+ROW]) for i in range(0,len(nodes),ROW)]
 def text(at,length):
  if at>len(pool) or length>len(pool)-at:raise ValueError()
  return pool[at:at+length].decode("utf-8").encode("utf-8")
 stack=[]
 try:
  for i,r in enumerate(rows):
   while stack and i==stack[-1]["end"]:
    frame=stack.pop()
    if frame["seen"]!=frame["count"]:return False
   tag,parent,end,count,at,length,key,kl,bits,reserved=r
   if tag>7 or end<=i or end>len(rows) or reserved:return False
   if parent!=(stack[-1]["index"] if stack else NONE):return False
   if stack:
    frame=stack[-1]
    if end>frame["end"]:return False
    frame["seen"]+=1
    if frame["tag"]==7:
     value=text(key,kl)
     if frame["previous"] is not None and value<=frame["previous"]:return False
     frame["previous"]=value
    elif key or kl:return False
   elif key or kl:return False
   if tag<6 and (end!=i+1 or count):return False
   if tag!=5 and (at or length):return False
   if tag in (0,5,6,7) and bits:return False
   if tag==1 and bits>1:return False
   if tag==3 and bits<(1<<63):return False
   if tag==4 and ((bits>>52)&0x7ff)==0x7ff:return False
   if tag==5:text(at,length)
   if tag>=6:stack.append(dict(index=i,end=end,count=count,seen=0,tag=tag,previous=None))
  while stack:
   frame=stack.pop()
   if frame["end"]!=len(rows) or frame["seen"]!=frame["count"]:return False
  return True
 except (ValueError,UnicodeError,IndexError):return False
