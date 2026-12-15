//! Test transport: typed Value -> unchanged serde::from_value<Context> and Context::validate.
use pipecat_services::{Content,Context,Role,ToolChoice,CompletionRequest};
use pipecat_core::Setting;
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
const ERRORS:[&str;17]=[
 "invalid Bedrock reasoning role or signature","invalid Bedrock redacted content","Bedrock history exceeds limit",
 "ambiguous or incomplete Gemini text Part","unowned or duplicate Gemini tool bookmark","Gemini tool history exceeds nesting limit",
 "invalid Gemini history signature or role","Gemini history exceeds size limit","invalid or oversized thinking signature",
 "signed thinking history exceeds size limit","thinking and refusal parts require assistant role","input audio requires user role",
 "tool result requires tool_call_id","tool calls require assistant role","tool calls require id, name and object arguments",
 "duplicate tool call id","tools require unique names and object schemas"];

fn typed_value(value:&Value)->Value {
 match value {
  Value::Null=>serde_json::json!(["null"]),
  Value::Bool(v)=>serde_json::json!(["bool",v]),
  Value::String(v)=>serde_json::json!(["str",v]),
  Value::Number(n)=>if let Some(v)=n.as_u64(){serde_json::json!(["u",v])}
   else if let Some(v)=n.as_i64(){serde_json::json!(["i",v.to_string()])}
   else{serde_json::json!(["f",n.as_f64().unwrap().to_bits()])},
  Value::Array(v)=>serde_json::json!(["arr",v.iter().map(typed_value).collect::<Vec<_>>()]),
  Value::Object(v)=>serde_json::json!(["obj",v.iter().map(|(k,v)|serde_json::json!([k,typed_value(v)])).collect::<Vec<_>>()]),
 }
}
fn witness(context:&Context)->Value {
 let messages=context.messages.iter().map(|m|{
  let role=match m.role {Role::System=>0,Role::Developer=>1,Role::User=>2,Role::Assistant=>3,Role::Tool=>4};
  let content=match &m.content {
   None=>Value::Null,
   Some(Content::Text(v))=>serde_json::json!({"text":v}),
   Some(Content::Parts(v))=>serde_json::json!({"parts":v}),
  };
  let calls=m.tool_calls.iter().map(|c|serde_json::json!({"id":c.id,"name":c.name,"arguments":typed_value(&c.arguments)})).collect::<Vec<_>>();
  serde_json::json!({"role":role,"content":content,"tool_calls":calls,"tool_call_id":m.tool_call_id,"name":m.name})
 }).collect::<Vec<_>>();
 let tools=context.tools.as_ref().map(|items|items.iter().map(|t|serde_json::json!({"name":t.name,"description":t.description,"parameters":typed_value(&t.parameters)})).collect::<Vec<_>>());
 let choice=match &context.tool_choice {
  None=>Value::Null,Some(ToolChoice::Auto)=>serde_json::json!(["auto"]),
  Some(ToolChoice::None)=>serde_json::json!(["none"]),Some(ToolChoice::Required)=>serde_json::json!(["required"]),
  Some(ToolChoice::Function(v))=>serde_json::json!(["function",v]),
 };
 serde_json::json!({"messages":messages,"tools":tools,"tool_choice":choice})
}
fn string_setting(s:&Setting<String>)->Value {
 match s {Setting::NotGiven=>serde_json::json!([0,null]),Setting::Null=>serde_json::json!([1,null]),
  Setting::Value(v)=>serde_json::json!([2,v])}
}
fn float_setting(s:&Setting<f64>)->Value {
 match s {Setting::NotGiven=>serde_json::json!([0,null]),Setting::Null=>serde_json::json!([1,null]),
  Setting::Value(v)=>serde_json::json!([2,v.to_bits()])}
}
fn unsigned_setting(s:&Setting<u64>)->Value {
 match s {Setting::NotGiven=>serde_json::json!([0,null]),Setting::Null=>serde_json::json!([1,null]),
  Setting::Value(v)=>serde_json::json!([2,v])}
}
fn request_witness(request:&CompletionRequest)->Value {
 let s=&request.settings;
 let mask=(matches!(&s.top_k,Setting::Value(_)) as u32)
  |((matches!(&s.frequency_penalty,Setting::Value(_)) as u32)<<1)
  |((matches!(&s.presence_penalty,Setting::Value(_)) as u32)<<2)
  |((matches!(&s.seed,Setting::Value(_)) as u32)<<3)
  |((matches!(&s.filter_incomplete_user_turns,Setting::Value(true)) as u32)<<4)
  |((matches!(&s.user_turn_completion_config,Setting::Value(_)) as u32)<<5);
 let settings_extra:Map<String,Value>=s.base.extra.iter().map(|(k,v)|(k.clone(),v.clone())).collect();
 serde_json::json!({"model":request.model,"system_instruction":request.system_instruction,
  "temperature":request.temperature.map(f64::to_bits),"max_tokens":request.max_tokens,
  "setting_model":string_setting(&s.base.model),"setting_system_instruction":string_setting(&s.system_instruction),
  "setting_temperature":float_setting(&s.temperature),"setting_max_tokens":unsigned_setting(&s.max_tokens),
  "setting_top_p":float_setting(&s.top_p),"unsupported_mask":mask,
  "request_extra":typed_value(&Value::Object(request.extra.clone())),
  "settings_extra":typed_value(&Value::Object(settings_extra)),"context":witness(&request.context)})
}
#[no_mangle]
pub unsafe extern "C" fn oracle_completion_request_value(np:*const u8,nl:u64,sp:*const u8,sl:u64,root:u32,out:*mut u8,capacity:u64)->u64 {
 let range=|p:*const u8,l:u64|->Option<&[u8]>{if l>1048576||(l>0&&p.is_null()){None}else if l==0{Some(&[])}else{Some(std::slice::from_raw_parts(p,l as usize))}};
 let(Some(nodes),Some(strings))=(range(np,nl),range(sp,sl))else{return u64::MAX};
 let Some(value)=value(nodes,strings,root as usize)else{return u64::MAX};
 let request=match serde_json::from_value::<CompletionRequest>(value){Ok(v)=>v,Err(_)=>return 0x80000e03};
 let result=serde_json::to_vec(&request_witness(&request)).unwrap();
 if result.len()>64*1024*1024{return u64::MAX}
 if !out.is_null(){
  if capacity<result.len() as u64{return 0x80000e04}
  std::ptr::copy_nonoverlapping(result.as_ptr(),out,result.len());
 }
 result.len() as u64
}
