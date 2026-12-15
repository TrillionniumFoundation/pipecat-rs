"""Test-only construction of the CTX1 typed Context view."""
from __future__ import annotations
import struct
from value_forest_fixture import Forest,Pool
MAGIC=0x31585443
MAX=1<<20
ROLES=['system','developer','user','assistant','tool']
KINDS=['bedrock_reasoning','bedrock_redacted','gemini_text','gemini_tool_metadata','text','image_url','image_url_detailed','input_audio','file','thinking','refusal','inline_data']
class StringPool(Pool):
 def add(self,value):
  raw=value.encode('utf8') if isinstance(value,str) else bytes(value)
  if not raw:return 0,0
  if raw not in self.memo:
   at=self.data.find(raw)
   if at>=0:self.memo[raw]=(at,len(raw))
   else:self.memo[raw]=(len(self.data),len(raw));self.data.extend(raw)
  return self.memo[raw]
def wire(context):
 pool=StringPool();forest=Forest();messages=[];parts=[];calls=[];tools=[]
 def optional(value):return [0,0,0] if value is None else [1,*pool.add(value)]
 for message in context.get('messages',[]):
  content=message.get('content');kind=0 if content is None else (1 if isinstance(content,str) else 2)
  text=pool.add(content) if kind==1 else (0,0);start=len(parts)
  if kind==2:
   for part in content:
    tag=KINDS.index(part['type']);flags=0;a=b=c=(0,0)
    if tag in (0,2,9):
     a=pool.add(part['text']);sig=part.get('signature');flags=int(sig is not None);b=pool.add(sig) if sig is not None else (0,0)
     if tag==2:flags|=2*int(part['thought'])+4*int(part.get('incomplete',False))
    elif tag==1:a=pool.add(bytes(part['data']))
    elif tag==3:
     a=pool.add(part['tool_call_id']);sig=part.get('signature');flags=int(sig is not None);b=pool.add(sig) if sig is not None else (0,0)
    elif tag in (4,10):a=pool.add(part['text'])
    elif tag in (5,6):
     a=pool.add(part['url'])
     if tag==6:b=pool.add(part['detail'])
    elif tag==7:a=pool.add(part['data']);b=pool.add(part['format'])
    elif tag==8:
     a=pool.add(part['data']);b=pool.add(part['mime_type']);name=part.get('filename');flags=int(name is not None);c=pool.add(name) if name is not None else (0,0)
    elif tag==11:a=pool.add(part['mime_type']);b=pool.add(part['data'])
    parts.append([tag,flags,*a,*b,*c,0,0,0,0])
  callstart=len(calls)
  for call in message.get('tool_calls',[]):calls.append([*pool.add(call['id']),*pool.add(call['name']),forest.add(call['arguments']),0,0,0])
  messages.append([ROLES.index(message['role']),kind,*text,start,len(parts)-start,callstart,len(calls)-callstart,*optional(message.get('tool_call_id')),*optional(message.get('name')),0,0])
 for tool in context.get('tools') or []:tools.append([*pool.add(tool['name']),*pool.add(tool['description']),forest.add(tool['parameters']),0,0,0])
 choice=context.get('tool_choice');ct=0;cs=(0,0)
 if isinstance(choice,str):ct=['auto','none','required'].index(choice)+1
 elif choice is not None:ct=4;cs=pool.add(choice['function'])
 header=[MAGIC,len(messages),len(parts),len(calls),len(tools),int(context.get('tools') is not None),ct,*cs,*([0]*7)]
 descriptor=struct.pack('<16I',*header)
 for rows,size in [(messages,16),(parts,12),(calls,8),(tools,8)]:
  descriptor+=b''.join(struct.pack('<'+str(size)+'I',*row) for row in rows)
 nodes,strings=forest.wire()
 return descriptor,bytes(pool.data),nodes,strings
def field(buffers,offset,value):
 out=list(buffers);d=bytearray(out[0]);struct.pack_into('<I',d,offset,value);out[0]=bytes(d);return tuple(out)
