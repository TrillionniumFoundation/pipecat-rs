//! Test-only borrowed boundary around the unchanged original RTVI decoder.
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
unsafe fn source<'a>(pointer: *const u8, size: usize) -> &'a [u8] {
    if size == 0 { &[] } else { std::slice::from_raw_parts(pointer, size) }
}
fn text_range(bytes: &[u8], start: usize, length: usize) -> Result<String, ()> {
    let end = start.checked_add(length).ok_or(())?;
    let selected = bytes.get(start..end).ok_or(())?;
    std::str::from_utf8(selected).map(str::to_owned).map_err(|_| ())
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_decode_original(
    wire: *const u8, size: usize, start: usize, length: usize,
    rate: u32, channels: u32, output: *mut u8, capacity: usize,
) -> u64 {
    if channels > u16::MAX.into() { return 0x80000001; }
    let text = match text_range(source(wire, size), start, length) {
        Ok(s) => s, Err(_) => return 0x80000001,
    };
    let audio = original::RawAudioData { base64_audio: text, sample_rate: rate,
                                         num_channels: channels as u16 };
    let decoded = match audio.decode() { Ok(v) => v, Err(_) => return 0x80000001 };
    if decoded.len() > capacity { return 0x80000002; }
    if !decoded.is_empty() {
        std::ptr::copy_nonoverlapping(decoded.as_ptr(), output, decoded.len());
    }
    decoded.len() as u64
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_batch_original(
    wire: *const u8, size: usize, index: *const u8, index_size: usize,
    rate: u32, channels: u32, output: *mut u8, capacity: usize,
    spans: *mut u8, spans_capacity: usize,
) -> u64 {
    if channels > u16::MAX.into() || index_size % 16 != 0 { return 0x80000001; }
    let bytes = source(wire, size);
    let mut items = Vec::new();
    for item in source(index, index_size).chunks_exact(16) {
        let start = u64::from_le_bytes(item[..8].try_into().unwrap()) as usize;
        let length = u64::from_le_bytes(item[8..].try_into().unwrap()) as usize;
        match text_range(bytes, start, length) {
            Ok(text) => items.push(text), Err(_) => return 0x80000001,
        }
    }
    let audio = original::RawAudioBatchData { base64_audio_batch: items, sample_rate: rate,
                                              num_channels: channels as u16 };
    let decoded = match audio.decode() { Ok(v) => v, Err(_) => return 0x80000001 };
    let total: usize = decoded.iter().map(Vec::len).sum();
    // The original returns Vec<Vec<u8>>; these limits belong to the borrowed ABI.
    if total > DEFAULT_MAX_MESSAGE_BYTES { return 0x80000005; }
    if total > capacity || index_size > spans_capacity { return 0x80000002; }
    let mut offset = 0usize;
    for (i, chunk) in decoded.iter().enumerate() {
        if !chunk.is_empty() {
            std::ptr::copy_nonoverlapping(chunk.as_ptr(), output.add(offset), chunk.len());
        }
        std::ptr::copy_nonoverlapping((offset as u64).to_le_bytes().as_ptr(), spans.add(i * 16), 8);
        std::ptr::copy_nonoverlapping((chunk.len() as u64).to_le_bytes().as_ptr(), spans.add(i * 16 + 8), 8);
        offset += chunk.len();
    }
    total as u64
}
