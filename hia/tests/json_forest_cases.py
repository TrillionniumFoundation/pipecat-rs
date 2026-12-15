"""Deterministic wire cases; expected Values come from the original Rust parser."""
from __future__ import annotations
import hashlib,json,random
MAX=1<<20
def quote(text,ascii=False):return json.dumps(text,ensure_ascii=ascii,separators=(',',':')).encode()
def groups():
 directed=[b'null',b'true',b'false',b'0',b'-0',b'0.0',b'-0.0',b'1e0',b'[]',b'{}',b'""',b'"hello"',
  b'  [1,true,null,"text",{},[]] \r\n',b'{"z":1,"a":[2,"x"],"z":true}',
  b'{"x":{"old":[1,2]},"\\u0078":{"new":3},"a":["z"]}',
  b'{"":0,"\\u0000":1,"":2}',b'{"a":[1,2,3],"a":null}',b'{"a":null,"a":[1,2,3]}',
  b'{"a":{"b":1,"b":2},"b":{"a":3,"a":4}}',b'{"a":1,"aa":2,"ab":3,"a":4}',
  quote('é中😀\x00\n"\\'),b'"\\ud83d\\ude00"',b'{"a":1,"\\u0061":2,"a":3}',
  '{"\U00010000":1,"\ue000":2,"\uffff":3,"é":4,"a":5}'.encode(),
  b'{"a":1e9999,"a":0}',b'{"a":0,"a":1e9999}',b'{"a":"\\ud800","a":0}']
 for number in [-(1<<63)-1,-(1<<63),-(1<<63)+1,-1,0,1,(1<<53)-1,1<<53,(1<<53)+1,(1<<63)-1,1<<63,(1<<64)-1,1<<64]:
  directed.append(str(number).encode())
 for number in [b'1.7976931348623157e308',b'1.7976931348623158e308',b'2.2250738585072014e-308',b'2.4703282292062328e-324',b'5e-324',b'-434090309.0e-49',b'-473874573081356.5632e30',b'184467440737095516150.987654321e-2',b'0e99999999999999999',b'-0e99999999999999999',b'1e-99999999999999999']:
  directed.extend([number,b'{"n":'+number+b'}',b'['+number+b','+number+b']'])
 for exponent in [-650,-324,-309,-308,-200,-20,-1,0,1,20,200,288,289,307,308,309,999]:
  for sign in ['', '-']:directed.append((sign+'12345678901234567890e'+str(exponent)).encode())
 for n in [0,1,2,125,126,127,128]:
  directed.extend([b'['*n+b'0'+b']'*n,b'{"x":'*n+b'null'+b'}'*n])
 for point in [0,1,8,9,10,12,13,31,32,34,47,92,127,128,2047,2048,0xd7ff,0xe000,0xffff,0x10000,0x10ffff]:
  s=chr(point);directed.extend([quote(s),quote(s,True),b'{'+quote(s)+b':0,'+quote(s,True)+b':1}'])
 directed.extend([b'',b' ',b'\xef\xbb\xbfnull',b'NaN',b'Infinity',b'-Infinity',b'01',b'+1',b'1.',b'1e',b'[1,]',b'{"x":}',b'{x:1}',b'null null',b'"\xff"',b'"\xed\xa0\x80"',b'"\\ud800"',b'"\\udc00"',b'"\\ud800\\u0000"',b'"\\q"',b'"\n"',b'{"a":0}x'])
 for byte in range(128):directed.append(b'["\\u0041'+bytes([byte])+b'",false]')
 rng=random.Random(0x4a534f4e464f5245)
 texts=['','a','b','é','中','😀','\x00','a\x00','\n','\\','"','same','prefix','prefixx','\ue000','\U00010000']
 numbers=['0','-0','1.0','-1','18446744073709551615','-9223372036854775808','2.2250738585072011e-308','-434090309.0e-49','0e99999999999999999','1e-9999']
 def node(depth=0):
  kind=rng.randrange(9 if depth<5 else 5)
  if kind==0:return rng.choice([b'null',b'true',b'false'])
  if kind==1:return quote(rng.choice(texts)+rng.choice(texts),bool(rng.randrange(2)))
  if kind==2:return rng.choice(numbers).encode()
  if kind==3:return str(rng.randrange(-(1<<63),1<<64)).encode()
  if kind==4:return ('%s%d.%de%+d'%('-' if rng.randrange(2) else '',rng.randrange(1<<62),rng.randrange(1<<62),rng.randrange(-250,250))).encode()
  if kind<7:return b'['+b','.join(node(depth+1) for _ in range(rng.randrange(6)))+b']'
  return b'{'+b','.join(quote(rng.choice(texts),bool(rng.randrange(2)))+b':'+node(depth+1) for _ in range(rng.randrange(7)))+b'}'
 random_docs=[node() for _ in range(1024)]
 mutations=[]
 for _ in range(384):
  b=bytearray(rng.choice(random_docs))
  if b:
   for _ in range(rng.randrange(1,4)):b[rng.randrange(len(b))]=rng.randrange(256)
  mutations.append(bytes(b))
 bounds=[b'['+b','.join([b'null']*(MAX//48-1))+b']',b'['+b','.join([b'null']*(MAX//48))+b']',
  b'"'+b'x'*(MAX-2)+b'"',b' '*(MAX-4)+b'null']
 duplicate=b'{'+b','.join([b'"x":0']*16383)+b'}'
 bounds.extend([duplicate,b'['+duplicate+b']',b'['+duplicate+b',null]',b'['+duplicate+b',null,]',
  b'{'+b','.join(quote('%05d'%i)+b':'+str(i).encode() for i in reversed(range(2048)))+b'}'])
 return [('directed',directed),('generated',random_docs),('mutations',mutations),('bounds',bounds)]
def cases():return [(name+'-'+str(i),data,name!='mutations') for name,rows in groups() for i,data in enumerate(rows)]
def input_digest(rows):
 h=hashlib.sha256()
 for label,data,exact in rows:
  h.update(label.encode()+b'\0');h.update(bytes([exact]));h.update(len(data).to_bytes(8,'little'));h.update(data)
 return h.hexdigest()
