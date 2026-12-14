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
pub struct ReceiveHost { session:original::TelephonySession,provider:u32,policy:u32,limit:usize }
#[no_mangle]
pub unsafe extern "C" fn pc_tel_receive_original_new(provider:u32,stream:*const u8,n:usize,
    rate:u32,enc:u32,limit:usize,policy:u32) -> *mut ReceiveHost {
    use original::{TelephonyCodec as T,TelephonySession as S,SequencePolicy as P};
    if provider>4 || rate==0 || policy>2 || (provider<=2 && rate!=8000)
       || (provider<=1 && enc!=0) || (provider==2 && enc>1) || (provider>=3 && enc!=2) {
        return std::ptr::null_mut();
    }
    let id=if provider==3 {""} else {
        if n==0 {return std::ptr::null_mut();}
        match std::str::from_utf8(bytes(stream,n)) {Ok(v)=>v,Err(_)=>return std::ptr::null_mut()}
    };
    let codec=match provider {
        0=>T::twilio(id),1=>T::plivo(id),
        2=>{let e=if enc==0 {"PCMU"} else {"PCMA"};T::telnyx(id,e,e)},
        3=>T::vonage(rate),4=>T::exotel(id,rate),_=>unreachable!()
    }.unwrap().with_max_message_bytes(limit);
    let normalized=if policy==2 {u32::from(provider<=1)}else{policy};
    let session=S::new(codec).with_sequence_policy(if normalized==0 {P::Unchecked}else{P::Monotonic});
    Box::into_raw(Box::new(ReceiveHost{session,provider,policy:normalized,limit}))
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_receive_original_free(host:*mut ReceiveHost) {
    if !host.is_null(){drop(Box::from_raw(host));}
}
fn receive_error(error:ProtocolError) -> u64 {
    let code=match error {
        ProtocolError::Sequence{..}=>5,
        ProtocolError::State("message after stop")=>4,
        ProtocolError::State("duplicate connected")=>6,
        ProtocolError::State("duplicate start")=>7,
        ProtocolError::State("media/control before start")=>8,
        ProtocolError::State("stop before start")=>9,
        other=>return 0x81000000 | (status(other)&0x7fffffff),
    };
    0x82000000|code
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_receive_original_accept(host:*mut ReceiveHost,
    data:*const u8,n:usize,binary:u32,out:*mut u8,capacity:usize,length:*mut u64) -> u64 {
    *length=0;
    if binary>1{return 0x81000001;}
    let h=&mut *host;
    if n>h.limit {return 0x81000002;}
    let wire=if binary==1 {WireMessage::Binary(bytes(data,n).to_vec())}else {
        match std::str::from_utf8(bytes(data,n)) {
            Ok(v)=>WireMessage::Text(v.to_owned()),Err(_)=>return 0x81000008,
        }
    };
    let event=match h.session.accept(&wire) {Ok(v)=>v,Err(e)=>return receive_error(e)};
    let encoded=serde_json::to_vec(&event_value(event,h.provider)).unwrap();
    assert!(encoded.len()<=capacity,"test oracle output allocation");
    std::ptr::copy_nonoverlapping(encoded.as_ptr(),out,encoded.len());
    *length=encoded.len() as u64;
    h.session.state() as u64
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_receive_original_snapshot(host:*mut ReceiveHost,out:*mut u8) {
    let h=&*host;let last=h.session.last_sequence();
    let fields=[u64::from(h.provider),u64::from(h.policy),h.session.state() as u64,
                u64::from(last.is_some()),last.unwrap_or(0)];
    for (i,v) in fields.iter().enumerate() {
        std::ptr::copy_nonoverlapping(v.to_le_bytes().as_ptr(),out.add(i*8),8);
    }
}
