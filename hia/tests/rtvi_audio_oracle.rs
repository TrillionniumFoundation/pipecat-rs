//! Test-only bridge to the unchanged original RTVI module.
use serde::{Deserialize, Serialize};
include!("dtmf.rs");
mod original;
const DEFAULT_MAX_MESSAGE_BYTES: usize = 1024 * 1024;
#[derive(Debug)]
enum ProtocolError {
    Json(serde_json::Error), Base64(base64::DecodeError),
    MissingField(&'static str), InvalidField(&'static str), State(&'static str), Size,
}
impl From<serde_json::Error> for ProtocolError {
    fn from(value: serde_json::Error) -> Self { Self::Json(value) }
}
impl From<base64::DecodeError> for ProtocolError {
    fn from(value: base64::DecodeError) -> Self { Self::Base64(value) }
}
fn check_size(size: usize, limit: usize) -> Result<(), ProtocolError> {
    if size > limit { Err(ProtocolError::Size) } else { Ok(()) }
}
unsafe fn export(value: Result<String, ProtocolError>, output: *mut u8, capacity: usize) -> u64 {
    let text = match value {
        Ok(text) => text,
        Err(ProtocolError::State(_)) => return 0x80000004,
        Err(ProtocolError::Size) => return 0x80000005,
        Err(_) => return 0x80000001,
    };
    if text.len() > capacity { return 0x80000002; }
    std::ptr::copy_nonoverlapping(text.as_ptr(), output, text.len());
    text.len() as u64
}
unsafe fn source<'a>(pointer: *const u8, size: usize) -> &'a [u8] {
    if size == 0 { &[] } else { std::slice::from_raw_parts(pointer, size) }
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_audio_original(
    pcm: *const u8, size: usize, rate: u32, channels: u32, id: u64,
    output: *mut u8, capacity: usize,
) -> u64 {
    if channels > u16::MAX.into() { return 0x80000001; }
    let result = original::RawAudioData::from_pcm16(source(pcm, size), rate, channels as u16)
        .and_then(|audio| original::Envelope::client(id.to_string(), &original::ClientCommand::RawAudio(audio)))
        .and_then(|envelope| envelope.encode());
    export(result, output, capacity)
}
#[no_mangle]
pub extern "C" fn pc_rtvi_original_client_new() -> *mut original::RtviClientCodec {
    Box::into_raw(Box::new(original::RtviClientCodec::default()))
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_original_client_free(client: *mut original::RtviClientCodec) {
    if !client.is_null() { drop(Box::from_raw(client)); }
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_original_client_encode(
    client: *mut original::RtviClientCodec, pcm: *const u8, size: usize,
    rate: u32, channels: u32, output: *mut u8, capacity: usize,
) -> u64 {
    if client.is_null() || channels > u16::MAX.into() { return 0x80000001; }
    // The original API returns an owned String; caller-capacity failures are
    // tested only on HIA, since that boundary has no original equivalent.
    export((*client).encode_audio(source(pcm, size), rate, channels as u16), output, capacity)
}
