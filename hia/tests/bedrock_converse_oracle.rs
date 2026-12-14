//! Test-only bridge to verbatim collected-body spans from the unchanged Bedrock client.
use pipecat_aws_bedrock::BedrockClient;
use pipecat_services::ServiceError;
use serde_json::{json,Value};
use std::io::{self,BufRead};
mod converse_probe;
fn bytes(s:&str)->Vec<u8>{(0..s.len()).step_by(2).map(|i|u8::from_str_radix(&s[i..i+2],16).unwrap()).collect()}
fn hx(b:&[u8])->String{b.iter().map(|x|format!("{x:02x}")).collect()}
fn run(c:&Value)->Value {
    // The full original crate is compiled and supplies the unchanged service types.
    // Transport is deliberately absent from this already-collected-body probe.
    let _full_client_type:Option<BedrockClient>=None;
    let data=bytes(c["body_hex"].as_str().unwrap());
    match converse_probe::decode(data,c["max_output"].as_u64().unwrap() as usize){
        Ok(Some(text))=>json!({"ok":true,"text_hex":hx(text.as_bytes())}),
        Ok(None)=>json!({"ok":true,"text_hex":null}),
        Err(e)=>{
            let code=match &e {
                ServiceError::InvalidRequest(s) if s=="inference output limit must be positive"=>0x80000501u32,
                ServiceError::Protocol(s) if s=="invalid Bedrock Converse JSON"=>0x80000502,
                ServiceError::Protocol(s) if s=="missing Bedrock Converse content"=>0x80000503,
                ServiceError::Protocol(s) if s=="Bedrock inference output exceeds configured limit"=>0x80000504,
                _=>panic!("unexpected original error {e}")
            };
            json!({"ok":false,"code":code,"error":e.to_string()})
        }
    }
}
fn main(){
    for line in io::stdin().lock().lines(){
        let line=line.unwrap();let c:Value=serde_json::from_str(&line).unwrap();println!("{}",run(&c));
    }
}
