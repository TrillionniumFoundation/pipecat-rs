//! Test-only bridge for unchanged original typed AudioHook admission.
use serde::{Deserialize,Serialize};
use serde_json::{Map,Value};
#[derive(Debug)]
pub enum ProtocolError {
    Json(serde_json::Error),
    InvalidField(&'static str),
    MessageTooLarge { limit:usize },
}
impl From<serde_json::Error> for ProtocolError {
    fn from(value:serde_json::Error)->Self {Self::Json(value)}
}
include!("original.rs");

unsafe fn source<'a>(p:*const u8,n:usize)-> &'a [u8] {
    if n==0 {&[]} else {std::slice::from_raw_parts(p,n)}
}
unsafe fn export(data:&[u8],out:*mut u8,cap:usize)->u64 {
    if data.len()>cap {return 0x80000002;}
    std::ptr::copy_nonoverlapping(data.as_ptr(),out,data.len());data.len() as u64
}
#[no_mangle]
pub unsafe extern "C" fn audiohook_control_original(
    p:*const u8,n:usize,limit:usize,out:*mut u8,cap:usize
)->u64 {
    if n>limit {return 0x80000007;}
    let text=match std::str::from_utf8(source(p,n)){Ok(v)=>v,Err(_)=>return 0x80000001};
    match ControlMessage::parse(text,limit) {
        Ok(value)=>{
            let position_bits=value.position.as_ref().map(|s|parse_position(s).unwrap().to_bits());
            let bytes=serde_json::to_vec(&serde_json::json!({"message":value,"position_bits":position_bits})).unwrap();
            export(&bytes,out,cap)
        },
        Err(error)=>match error {
            ProtocolError::InvalidField("AudioHook version")=>0x80000004,
            ProtocolError::InvalidField("AudioHook envelope")=>0x80000005,
            ProtocolError::InvalidField("AudioHook position")=>0x80000006,
            ProtocolError::MessageTooLarge{..}=>0x80000007,
            _=>0x80000001,
        }
    }
}
