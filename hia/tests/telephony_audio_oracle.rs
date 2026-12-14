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
unsafe fn string<'a>(p: *const u8, n: usize) -> Result<&'a str, u64> {
    std::str::from_utf8(bytes(p,n)).map_err(|_| 0x80000008)
}
fn status(error: ProtocolError) -> u64 {
    match error {
        ProtocolError::MessageTooLarge { .. } => 0x80000005,
        ProtocolError::UnsupportedMessage(_) => 0x80000007,
        ProtocolError::InvalidField("output audio format") => 0x80000002,
        ProtocolError::SampleRateMismatch { .. } => 0x80000003,
        ProtocolError::InvalidField("PCM16 channel alignment") | ProtocolError::Audio(_) => 0x80000004,
        _ => 0x80000001,
    }
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_audio_original(provider: u32, stream: *const u8,
    stream_len: usize, rate: u32, encoding: u32, limit: usize, data: *const u8,
    size: usize, mode: u32, input_encoding: u32, input_rate: u32, channels: u32,
    out: *mut u8, capacity: usize) -> u64 {
    use original::TelephonyCodec as T;
    if provider > 4 || rate == 0 || (provider <= 2 && rate != 8000)
        || (provider <= 1 && encoding != 0) || (provider == 2 && encoding > 1)
        || (provider >= 3 && encoding != 2) { return 0x80000001; }
    let id = if provider == 3 { "" } else {
        if stream_len == 0 { return 0x80000001; }
        match string(stream,stream_len) { Ok(v)=>v,Err(e)=>return e }
    };
    let codec = match provider {
        0 => T::twilio(id), 1 => T::plivo(id),
        2 => { let e=if encoding==0 {"PCMU"} else {"PCMA"}; T::telnyx(id,e,e) },
        3 => T::vonage(rate), 4 => T::exotel(id,rate), _ => unreachable!(),
    };
    let codec = match codec { Ok(v)=>v.with_max_message_bytes(limit),Err(e)=>return status(e) };
    use original::{AudioEncoding as A, EncodedAudio};
    let message = if mode == 1 { codec.encode_pcm16(bytes(data, size), input_rate) }
    else {
        let enc = match input_encoding { 0=>A::Pcmu,1=>A::Pcma,2=>A::Pcm16Le,_=>return 0x80000002 };
        if channels > u16::MAX.into() { return 0x80000002; }
        codec.encode_audio(&EncodedAudio { data: bytes(data,size).to_vec(),encoding:enc,
            sample_rate:input_rate,channels:channels as u16 })
    };
    let payload = match message {
        Ok(None)=>return 0, Ok(Some(WireMessage::Text(v)))=>v.into_bytes(),
        Ok(Some(WireMessage::Binary(v)))=>v, Err(e)=>return status(e),
    };
    if payload.len()>capacity { return 0x80000006; }
    if !payload.is_empty() { std::ptr::copy_nonoverlapping(payload.as_ptr(),out,payload.len()); }
    payload.len() as u64
}
