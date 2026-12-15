"""S3 media URI corpus; original prepare supplies all expected outcomes."""
from __future__ import annotations
import hashlib,ipaddress,random,struct
from bedrock_body_cases import cases as body_cases

def request(uri):
 return dict(streaming=False,request=dict(model='us.amazon.nova-lite-v1:0',context=dict(messages=[dict(role='user',content=[dict(type='file',data=uri,mime_type='application/pdf',filename='document')])])) )

def cases():
 rows=[];seen=set()
 def add(label,uri):
  assert isinstance(uri,str) and uri.startswith('s3://')
  if uri in seen:return
  seen.add(uri);rows.append((label+'/'+str(len(rows)),uri))
 for label,case in body_cases():
  context=case.get('request',{}).get('context',{})
  if not isinstance(context,dict):continue
  for message in context.get('messages',[]):
   if not isinstance(message,dict):continue
   content=message.get('content')
   if isinstance(content,list):
    for part in content:
     uri=part.get('data')
     if isinstance(uri,str) and uri.startswith('s3://'):add('original-body',uri)
 for c in [chr(i) for i in range(128)]+['é','中','😀','\u0085','\u00a0','\u2003','\u2028','\u2029','\uff1a','\uff10']:
  for uri in ['s3://'+c,'s3://'+c+'bucket/key','s3://buck'+c+'et/key','s3://bucket'+c+'/key',
              's3://bucket/'+c+'key','s3://bucket/key'+c,'s3://bucket:'+c+'/key',
              's3://bucket:12'+c+'3/key','s3://'+c+'@bucket/key',
              's3://:'+c+'@bucket/key','s3://['+c+'::1]/key','s3://[::1]'+c+'/key']:
   add('character-position',uri)
 hosts=['bucket','',':','[::1]','[::]','bucket:80','bucket:80\\path','bucket%00']
 users=['',':','::','user','user:',':password','\t',':\n','\x00','%00','%40','@','@@','\t:\r']
 for host in hosts:
  for user in users:
   for tail in ('','/key','?','#','/a@b','/a\\b'):add('userinfo','s3://'+user+'@'+host+tail)
 for port in ['', '0','00','00080','65535','65536','999999999999999999999','-1','+1','1.0','abc','１２','\t8\n0\r']:
  for host in ['bucket','[::1]','[::ffff:192.0.2.1]']:
   for tail in ('','/key','\\path','\\@other','?','#'):add('port','s3://'+host+':'+port+tail)
 append_addresses(add)
 return rows

def append_addresses(add):
 ipv6=['','0',':','::',':::','::1','1::','1:2:3:4:5:6:7:8','1:2:3:4:5:6:7','1:2:3:4:5:6:7:8:9',
       '1:2:3:4:5:6:7::','::1:2:3:4:5:6:7','1::2::3','::ffff:192.0.2.1','::192.0.2.1',
       '1:2:3:4:5:6:192.0.2.1','1:2:3:4:5:6::192.0.2.1','fe80::1%zone','fe80::1%25zone']
 for pieces in range(10):
  for at in range(pieces+1):ipv6.append(':'.join(['abcd']*at)+'::'+':'.join(['0000']*(pieces-at)))
 for item in ipv6:
  for tail in ('','/key',':80/key',':/key','x/key',']/key','\\key'):add('ipv6-shape','s3://['+item+']'+tail)
 for octet in ['0','1','9','10','99','100','255','256','999','00','01','-1','0x1','1.0','']:
  for position in range(4):
   parts=['192','0','2','1'];parts[position]=octet
   for prefix in ('::ffff:','1:2:3:4:5:6:', '1:2:3:4:5:', '1:2:3:4:5::'):add('ipv4-tail','s3://['+prefix+'.'.join(parts)+']/key')
 rng=random.Random(0x5333555249)
 for _ in range(512):
  addr=ipaddress.IPv6Address(rng.getrandbits(128))
  for text in (addr.compressed,addr.exploded.upper()):add('ipv6-generated','s3://['+text+']/key')
 for base in ['s3://bucket/key','s3://bucket:65535/key','s3://@bucket/key','s3://:@bucket/key',
              's3://[2001:db8::1]/key','s3://[::ffff:192.0.2.1]:80/key']:
  for at in range(5,len(base)+1):
   for ignored in ('\t','\n','\r','\t\n\r'):add('ignored-chars',base[:at]+ignored+base[at:])
 for suffix in ['\x00','\x01','\x1f',' ','\t\n\r',' \x00\n']:
  for base in ['s3://bucket','s3://bucket:80','s3://[::1]','s3://@bucket','s3://:@bucket','s3://bucket/key']:add('trailing-c0',base+suffix)
 alphabet='abcdefghijklmnopqrstuvwxyz0123456789:@[]/.?%#\\ <>|^\x00\x01\t\n\r'+'中é'
 for _ in range(1536):
  text=''.join(rng.choice(alphabet) for _ in range(rng.randrange(0,65)));add('seeded-uri','s3://'+text)

def input_digest(rows):
 h=hashlib.sha256()
 for label,uri in rows:
  for raw in (label.encode(),uri.encode()):h.update(struct.pack('<Q',len(raw)));h.update(raw)
 return h.hexdigest()
