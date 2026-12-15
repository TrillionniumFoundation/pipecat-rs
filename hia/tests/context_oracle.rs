//! Test transport only: CTX1 -> unchanged original Context::validate.
use pipecat_services::{Content,ContentPart,Context,Message,Role,ServiceError,ToolCall,ToolChoice,ToolDefinition};
use serde_json::{Map,Number,Value};
fn get(data:&[u8],at:usize,width:usize)->Option<u64>{
 let s=data.get(at..at.checked_add(width)?)?;let mut v=0;
 for (i,b) in s.iter().enumerate(){v|=(*b as u64)<<(i*8)}Some(v)
}
fn field(data:&[u8],at:usize,offset:usize)->Option<usize>{Some(get(data,at.checked_add(offset)?,4)? as usize)}
fn raw<'a>(pool:&'a [u8],at:usize,len:usize)->Option<&'a [u8]>{pool.get(at..at.checked_add(len)?)}
fn string(pool:&[u8],at:usize,len:usize)->Option<String>{Some(std::str::from_utf8(raw(pool,at,len)?).ok()?.to_owned())}
fn text(data:&[u8],pool:&[u8],at:usize,offset:usize)->Option<String>{string(pool,field(data,at,offset)?,field(data,at,offset+4)?)}
fn opt(data:&[u8],pool:&[u8],at:usize,offset:usize)->Option<Option<String>>{
 match field(data,at,offset)?{0=>Some(None),1=>Some(Some(text(data,pool,at,offset+4)?)),_=>None}
}
fn value(nodes:&[u8],pool:&[u8],root:usize)->Option<Value>{
 let f=|i:usize,o:usize|field(nodes,i.checked_mul(48)?,o);
 if nodes.len()%48!=0||root>=nodes.len()/48{return None}
 let end=f(root,8)?;if end<=root||end>nodes.len()/48{return None}
 let mut slots:Vec<Option<Value>>=(root..end).map(|_|None).collect();
 for i in (root..end).rev(){
  let bits=get(nodes,i*48+32,8)?;
  let v=match f(i,0)?{
   0=>Value::Null,1=>Value::Bool(bits!=0),2=>Value::Number(Number::from(bits)),
   3=>Value::Number(Number::from(bits as i64)),4=>Value::Number(Number::from_f64(f64::from_bits(bits))?),
   5=>Value::String(string(pool,f(i,16)?,f(i,20)?)?),
   6|7=>{
    let object=f(i,0)?==7;let stop=f(i,8)?;let mut child=i+1;let mut array=Vec::new();let mut map=Map::new();
    while child<stop{
     let v=slots.get_mut(child-root)?.take()?;
     if object{map.insert(string(pool,f(child,24)?,f(child,28)?)?,v);}else{array.push(v)}
     let next=f(child,8)?;if next<=child||next>stop{return None}child=next;
    }
    if object{Value::Object(map)}else{Value::Array(array)}
   },_=>return None
  };slots[i-root]=Some(v);
 }slots[0].take()
}
fn context(d:&[u8],pool:&[u8],nodes:&[u8],strings:&[u8])->Option<Context>{
 if d.len()<64||get(d,0,4)?!=0x31585443{return None}
 let mc=field(d,0,4)?;let pc=field(d,0,8)?;let cc=field(d,0,12)?;let tc=field(d,0,16)?;
 let pb=64+mc.checked_mul(64)?;let cb=pb+pc.checked_mul(48)?;let tb=cb+cc.checked_mul(32)?;
 if tb+tc.checked_mul(32)?!=d.len(){return None}
 let mut messages=Vec::new();
 for m in 0..mc{
  let at=64+m*64;
  let role=match field(d,at,0)?{0=>Role::System,1=>Role::Developer,2=>Role::User,3=>Role::Assistant,4=>Role::Tool,_=>return None};
  let content=match field(d,at,4)?{
   0=>None,1=>Some(Content::Text(text(d,pool,at,8)?)),
   2=>{
    let mut parts=Vec::new();let first=field(d,at,16)?;let count=field(d,at,20)?;
    if first.checked_add(count)?>pc{return None}
    for i in first..first+count{
     let p=pb+i*48;let flags=field(d,p,4)?;
     let sig=||if flags&1==0{Some(None)}else{Some(Some(text(d,pool,p,16)?))};
     let part=match field(d,p,0)?{
      0=>ContentPart::BedrockReasoning{text:text(d,pool,p,8)?,signature:sig()?},
      1=>ContentPart::BedrockRedacted{data:raw(pool,field(d,p,8)?,field(d,p,12)?)?.to_vec()},
      2=>ContentPart::GeminiText{text:text(d,pool,p,8)?,thought:flags&2!=0,signature:sig()?,incomplete:flags&4!=0},
      3=>ContentPart::GeminiToolMetadata{tool_call_id:text(d,pool,p,8)?,signature:sig()?},
      4=>ContentPart::Text{text:text(d,pool,p,8)?},
      5=>ContentPart::ImageUrl{url:text(d,pool,p,8)?},
      6=>ContentPart::ImageUrlDetailed{url:text(d,pool,p,8)?,detail:text(d,pool,p,16)?},
      7=>ContentPart::InputAudio{data:text(d,pool,p,8)?,format:text(d,pool,p,16)?},
      8=>ContentPart::File{data:text(d,pool,p,8)?,mime_type:text(d,pool,p,16)?,filename:if flags&1==0{None}else{Some(text(d,pool,p,24)?)}},
      9=>ContentPart::Thinking{text:text(d,pool,p,8)?,signature:sig()?},
      10=>ContentPart::Refusal{text:text(d,pool,p,8)?},
      11=>ContentPart::InlineData{mime_type:text(d,pool,p,8)?,data:text(d,pool,p,16)?},_=>return None
     };parts.push(part);
    }Some(Content::Parts(parts))
   },_=>return None
  };
  let first=field(d,at,24)?;let count=field(d,at,28)?;if first.checked_add(count)?>cc{return None}
  let mut tool_calls=Vec::new();
  for i in first..first+count{let p=cb+i*32;tool_calls.push(ToolCall{id:text(d,pool,p,0)?,name:text(d,pool,p,8)?,arguments:value(nodes,strings,field(d,p,16)?)?});}
  messages.push(Message{role,content,tool_calls,tool_call_id:opt(d,pool,at,32)?,name:opt(d,pool,at,44)?});
 }
 let tools=if field(d,0,20)?==0{None}else{
  let mut v=Vec::new();for i in 0..tc{let p=tb+i*32;v.push(ToolDefinition{name:text(d,pool,p,0)?,description:text(d,pool,p,8)?,parameters:value(nodes,strings,field(d,p,16)?)?});}Some(v)
 };
 let tool_choice=match field(d,0,24)?{0=>None,1=>Some(ToolChoice::Auto),2=>Some(ToolChoice::None),3=>Some(ToolChoice::Required),4=>Some(ToolChoice::Function(text(d,pool,0,28)?)),_=>return None};
 Some(Context{messages,tools,tool_choice})
}
const ERRORS:[&str;17]=[
 "invalid Bedrock reasoning role or signature","invalid Bedrock redacted content","Bedrock history exceeds limit",
 "ambiguous or incomplete Gemini text Part","unowned or duplicate Gemini tool bookmark","Gemini tool history exceeds nesting limit",
 "invalid Gemini history signature or role","Gemini history exceeds size limit","invalid or oversized thinking signature",
 "signed thinking history exceeds size limit","thinking and refusal parts require assistant role","input audio requires user role",
 "tool result requires tool_call_id","tool calls require assistant role","tool calls require id, name and object arguments",
 "duplicate tool call id","tools require unique names and object schemas"];
#[no_mangle]
pub unsafe extern "C" fn oracle_context(dp:*const u8,dl:u64,pp:*const u8,pl:u64,np:*const u8,nl:u64,sp:*const u8,sl:u64)->u64{
 let range=|p:*const u8,l:u64|->Option<&[u8]>{if l>1048576||(l>0&&p.is_null()){None}else if l==0{Some(&[])}else{Some(std::slice::from_raw_parts(p,l as usize))}};
 let (Some(d),Some(p),Some(n),Some(s))=(range(dp,dl),range(pp,pl),range(np,nl),range(sp,sl))else{return u64::MAX};
 if std::mem::size_of::<Value>()!=32||pipecat_core::NativeLlmContinuation::MAX_ARGUMENT_DEPTH!=128{return u64::MAX}
 let Some(context)=context(d,p,n,s)else{return u64::MAX};
 match context.validate(){Ok(())=>0,Err(ServiceError::InvalidRequest(e))=>ERRORS.iter().position(|v|*v==e).map(|i|0x80000b10+i as u64).unwrap_or(u64::MAX),_=>u64::MAX}
}
