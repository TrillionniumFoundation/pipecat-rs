//! Test-only bridge to the verbatim original run_stream body with synthetic ready chunks.
use pipecat_aws_bedrock::protocol::{BedrockBlock,BedrockEvent};
use pipecat_services::{FinishReason,ServiceError};
use serde_json::{json,Value};
use std::io::{self,BufRead};
mod records_probe;
fn hx(b: &[u8]) -> String { b.iter().map(|x|format!("{x:02x}")).collect() }
fn bytes(s:&str)->Vec<u8> {
    assert!(s.len()%2==0);
    (0..s.len()).step_by(2).map(|i|u8::from_str_radix(&s[i..i+2],16).unwrap()).collect()
}
fn block(b:BedrockBlock)->Value {
    match b {
        BedrockBlock::Text(s)=>json!({"kind":"text","text_hex":hx(s.as_bytes())}),
        BedrockBlock::Reasoning{text,signature}=>json!({"kind":"reasoning","text_hex":hx(text.as_bytes()),
            "signature_hex":signature.as_ref().map(|s|hx(s.as_bytes()))}),
        BedrockBlock::Redacted(b)=>json!({"kind":"redacted","bytes_hex":hx(&b)}),
        BedrockBlock::Tool(t)=>json!({"kind":"tool","id_hex":hx(t.id.as_bytes()),"name_hex":hx(t.name.as_bytes()),
            "arguments":t.arguments})
    }
}
fn event(e:BedrockEvent)->Value {
    match e {
        BedrockEvent::Started=>json!({"kind":"started"}),
        BedrockEvent::ContentStarted=>json!({"kind":"content_started"}),
        BedrockEvent::TextDelta(s)=>json!({"kind":"text_delta","text_hex":hx(s.as_bytes())}),
        BedrockEvent::ThoughtDelta(s)=>json!({"kind":"thought_delta","text_hex":hx(s.as_bytes())}),
        BedrockEvent::Checkpoint(bs)=>json!({"kind":"checkpoint","blocks":bs.into_iter().map(block).collect::<Vec<_>>()}),
        BedrockEvent::Usage(u)=>json!({"kind":"usage","prompt":u.prompt_tokens,"completion":u.completion_tokens,
            "total":u.total_tokens,"cache_read":u.cache_read_input_tokens,"cache_write":u.cache_creation_input_tokens,
            "reasoning":u.reasoning_tokens}),
        BedrockEvent::Completed{blocks,reason}=>{
            let (tag,other)=match reason {
                FinishReason::Stop=>(1,None),
                FinishReason::ToolCalls=>(2,None),
                FinishReason::Length=>(3,None),
                FinishReason::ContentFilter=>(4,None),
                FinishReason::Other(s)=>(5,Some(hx(s.as_bytes()))),
            };
            json!({"kind":"completed","reason":tag,"other_hex":other,"blocks":blocks.into_iter().map(block).collect::<Vec<_>>()})
        }
    }
}
fn error(e:ServiceError)->Value {
    let code=match &e {
        ServiceError::Protocol(s) if s=="Bedrock response exceeds configured limit"=>0x80000610u32,
        ServiceError::Protocol(s) if s=="invalid Bedrock EventStream prelude"=>0x80000611,
        ServiceError::Protocol(s) if s=="truncated Bedrock EventStream record"=>0x80000612,
        ServiceError::Protocol(s) if s=="Bedrock output exceeds configured limit"=>0x80000202u32,
        ServiceError::Protocol(s) if s=="Bedrock tool blocks require an explicit tool_use completion"=>0x80000203,
        ServiceError::Unsupported(s) if s=="Bedrock stream event"=>0x80000301,
        ServiceError::Unsupported(s) if s=="Bedrock output content variant"=>0x80000302,
        ServiceError::Provider{kind,..}=>0x80000400+match kind.as_str(){
            "validationException"=>1,"throttlingException"=>2,"serviceUnavailableException"=>3,
            "modelStreamErrorException"=>4,"internalServerException"=>5,_=>0},
        ServiceError::Protocol(_)=>0x80000201,
        _=>panic!("unexpected original error: {e}")
    };
    json!({"ok":false,"code":code,"error":e.to_string()})
}

async fn run(c:&Value)->Value{
    let chunks=c["chunks_hex"].as_array().unwrap().iter().map(|x|bytes(x.as_str().unwrap())).collect();
    let (result,events)=records_probe::run(chunks,c["max_event"].as_u64().unwrap() as usize,
        c["max_output"].as_u64().unwrap() as usize,c["max_response"].as_u64().unwrap() as usize).await;
    json!({"events":events.into_iter().map(event).collect::<Vec<_>>(),
        "terminal":match result{Ok(())=>json!({"ok":true}),Err(e)=>error(e)}})
}
#[tokio::main(flavor="current_thread")]
async fn main(){
    for line in io::stdin().lock().lines(){
        let line=line.unwrap();let c:Value=serde_json::from_str(&line).unwrap();println!("{}",run(&c).await);
    }
}
