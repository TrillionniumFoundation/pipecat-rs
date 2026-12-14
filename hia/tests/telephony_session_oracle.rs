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
pub struct Host { session: original::TelephonySession, provider: u32, policy: u32 }
#[no_mangle]
pub extern "C" fn pc_tel_original_new(provider: u32, policy: u32) -> *mut Host {
    use original::{TelephonyCodec as C, SequencePolicy as P, TelephonySession as S};
    let codec = match provider {
        0 => C::twilio("stream"), 1 => C::plivo("stream"),
        2 => C::telnyx("stream", "PCMU", "PCMU"), 3 => C::vonage(16000),
        4 => C::exotel("stream", 8000), _ => return std::ptr::null_mut(),
    }.unwrap();
    let normalized = if policy == 2 { u32::from(provider <= 1) } else { policy };
    if normalized > 1 { return std::ptr::null_mut(); }
    let session = S::new(codec).with_sequence_policy(if normalized == 0 { P::Unchecked } else { P::Monotonic });
    Box::into_raw(Box::new(Host { session, provider, policy: normalized }))
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_original_free(host: *mut Host) {
    if !host.is_null() { drop(Box::from_raw(host)); }
}
unsafe fn bytes<'a>(p: *const u8, n: usize) -> &'a [u8] {
    if n == 0 { &[] } else { std::slice::from_raw_parts(p, n) }
}
fn message(data: &[u8], binary: bool) -> Result<WireMessage, ProtocolError> {
    if binary { Ok(WireMessage::Binary(data.to_vec())) }
    else { std::str::from_utf8(data).map(|s| WireMessage::Text(s.into())).map_err(|_| ProtocolError::InvalidField("UTF8")) }
}
unsafe fn words(out: *mut u8, values: &[u64]) {
    for (i, value) in values.iter().enumerate() {
        std::ptr::copy_nonoverlapping(value.to_le_bytes().as_ptr(), out.add(i * 8), 8);
    }
}
fn error(value: ProtocolError) -> u64 {
    match value {
        ProtocolError::Sequence { .. } => 0x80000005,
        ProtocolError::State("message after stop") => 0x80000004,
        ProtocolError::State("duplicate connected") => 0x80000006,
        ProtocolError::State("duplicate start") => 0x80000007,
        ProtocolError::State("media/control before start") => 0x80000008,
        ProtocolError::State("stop before start") => 0x80000009,
        _ => 0x80000002,
    }
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_original_parse(host: *mut Host, data: *const u8, size: usize, binary: u32, out: *mut u8) -> u64 {
    use original::EventKind as E;
    let packet = match message(bytes(data,size),binary != 0) { Ok(v) => v, Err(e) => return error(e) };
    let event = match (*host).session.codec().parse(&packet) { Ok(v) => v, Err(e) => return error(e) };
    let kind = match event.kind {
        E::Connected { .. } => 0, E::Start(_) => 1, E::Media { .. } => 2,
        E::Dtmf { .. } => 3, E::Mark { .. } => 4, E::Stop { .. } => 5,
        E::Cleared => 6, E::Notify { .. } => 7, E::Error { .. } => 8, E::Unknown { .. } => 9,
    };
    words(out,&[kind,u64::from(event.sequence.is_some()),event.sequence.unwrap_or(0)]);0
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_original_accept(host: *mut Host, data: *const u8, size: usize, binary: u32) -> u64 {
    let packet = match message(bytes(data,size),binary != 0) { Ok(v) => v, Err(e) => return error(e) };
    match (*host).session.accept(&packet) { Ok(_) => (*host).session.state() as u64, Err(e) => error(e) }
}
#[no_mangle]
pub unsafe extern "C" fn pc_tel_original_snapshot(host: *mut Host, out: *mut u8) {
    let h=&*host;let last=h.session.last_sequence();
    words(out,&[h.provider.into(),h.policy.into(),h.session.state() as u64,u64::from(last.is_some()),last.unwrap_or(0)]);
}
