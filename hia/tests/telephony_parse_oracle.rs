//! Test-only boundary around the unchanged original telephony implementation.
extern crate self as pipecat_audio;
use serde::{Deserialize, Serialize};
include!("dtmf.rs");
include!("wire.rs");
mod original;
mod rtvi;
mod g711;
pub use g711::{pcm_to_ulaw, pcm_to_alaw, ulaw_to_pcm, alaw_to_pcm};
#[derive(Debug)]
pub enum AudioError { IncompleteFrame { length: usize, frame_bytes: usize } }
pub type Result<T, E = AudioError> = std::result::Result<T, E>;
include!("pcm_decoder.rs");
#[derive(Debug)]
pub enum ProtocolError {
    Json(serde_json::Error), Base64(base64::DecodeError), Audio(AudioError),
    MissingField(&'static str), InvalidField(&'static str), State(&'static str),
    UnsupportedEncoding(String), UnsupportedMessage(String), StreamMismatch,
    MessageTooLarge { limit: usize }, SampleRateMismatch { expected: u32, actual: u32 },
    Sequence { previous: u64, received: u64 },
}
impl From<serde_json::Error> for ProtocolError {
    fn from(v: serde_json::Error) -> Self { Self::Json(v) }
}
impl From<base64::DecodeError> for ProtocolError {
    fn from(v: base64::DecodeError) -> Self { Self::Base64(v) }
}
impl From<AudioError> for ProtocolError {
    fn from(v: AudioError) -> Self { Self::Audio(v) }
}

unsafe fn bytes<'a>(p: *const u8, n: usize) -> &'a [u8] {
    if n == 0 { &[] } else { std::slice::from_raw_parts(p, n) }
}
fn status(error: ProtocolError) -> u64 {
    match error {
        ProtocolError::MessageTooLarge { .. } => 0x80000002,
        ProtocolError::UnsupportedEncoding(_) | ProtocolError::UnsupportedMessage(_) => 0x80000005,
        ProtocolError::SampleRateMismatch { .. } => 0x80000006,
        ProtocolError::StreamMismatch => 0x80000007,
        ProtocolError::Json(_) | ProtocolError::InvalidField("UTF-8 JSON") => 0x80000008,
        ProtocolError::Base64(_) => 0x80000009,
        ProtocolError::Audio(_) | ProtocolError::InvalidField("PCM16 channel alignment") => 0x8000000a,
        _ => 0x80000004,
    }
}
fn encoding(e: original::AudioEncoding) -> u32 {
    match e { original::AudioEncoding::Pcmu=>0, original::AudioEncoding::Pcma=>1,
              original::AudioEncoding::Pcm16Le=>2 }
}
fn event_value(event: original::TelephonyEvent, provider: u32) -> serde_json::Value {
    use original::EventKind as K;
    use serde_json::json;
    let (kind,data) = match event.kind {
        K::Connected { protocol,version,content_type } => (0,json!({
            "protocol":protocol,"version":version,"content_type":content_type})),
        K::Start(v) => (1,json!({"stream_id":v.stream_id,"call_id":v.call_id,
            "account_id":v.account_id,"encoding":encoding(v.encoding),
            "sample_rate":v.sample_rate,"channels":v.channels,"tracks":v.tracks,
            "custom_parameters":v.custom_parameters,"metadata":v.metadata})),
        K::Media { audio,track,chunk,timestamp_ms } => (2,json!({
            "audio":audio.data,"encoding":encoding(audio.encoding),"sample_rate":audio.sample_rate,
            "channels":audio.channels,"track":track,"chunk":chunk,"timestamp_ms":timestamp_ms})),
        K::Dtmf { digit,track,duration_ms } => (3,json!({
            "digit":digit.as_str(),"track":track,"duration_ms":duration_ms})),
        K::Mark { name } => (4,json!({"name":name})),
        K::Stop { metadata } => (5,json!({"metadata":metadata})),
        K::Cleared => (6,json!({})),
        K::Notify { payload } => (7,json!({"payload":payload})),
        K::Error { payload } => (8,json!({"payload":payload})),
        K::Unknown { event,message } => (9,json!({"event":event,"message":message})),
    };
    json!({"provider":provider,"stream_id":event.stream_id,"sequence":event.sequence,
           "kind":kind,"data":data})
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_parse_original(provider:u32,stream:*const u8,stream_len:usize,
    rate:u32,enc:u32,limit:usize,data:*const u8,size:usize,binary:u32,out:*mut u8,capacity:usize) -> u64 {
    use original::TelephonyCodec as T;
    if provider>4 || rate==0 || (provider<=2 && rate!=8000)
       || (provider<=1 && enc!=0) || (provider==2 && enc>1)
       || (provider>=3 && enc!=2) || binary>1 { return 0x80000001; }
    let id = if provider==3 { "" } else {
        if stream_len==0 {return 0x80000001;}
        match std::str::from_utf8(bytes(stream,stream_len)) {Ok(v)=>v,Err(_)=>return 0x80000008}
    };
    let codec = match provider {
        0=>T::twilio(id),1=>T::plivo(id),
        2=>{let e=if enc==0 {"PCMU"}else{"PCMA"};T::telnyx(id,e,e)},
        3=>T::vonage(rate),4=>T::exotel(id,rate),_=>unreachable!(),
    };
    let codec=match codec {Ok(v)=>v.with_max_message_bytes(limit),Err(e)=>return status(e)};
    if size>limit {return 0x80000002;}
    let wire = if binary==1 {WireMessage::Binary(bytes(data,size).to_vec())} else {
        match std::str::from_utf8(bytes(data,size)) {
            Ok(v)=>WireMessage::Text(v.to_owned()),Err(_)=>return 0x80000008,
        }
    };
    let result=match codec.parse(&wire) {Ok(v)=>event_value(v,provider),Err(e)=>return status(e)};
    let encoded=serde_json::to_vec(&result).unwrap();
    if encoded.len()>capacity {return 0x8000000b;}
    if !encoded.is_empty() {std::ptr::copy_nonoverlapping(encoded.as_ptr(),out,encoded.len());}
    encoded.len() as u64
}
