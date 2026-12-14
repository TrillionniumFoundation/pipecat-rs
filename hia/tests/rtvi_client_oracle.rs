//! Test-only FFI bridge; original.rs and dtmf.rs are exact original source copies.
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
fn status(error: &ProtocolError) -> u64 {
    match error {
        ProtocolError::Size => 0x80000006,
        ProtocolError::InvalidField("RTVI label") => 0x80000004,
        ProtocolError::InvalidField("RTVI type") => 0x80000005,
        ProtocolError::MissingField(_) => 0x80000007,
        ProtocolError::InvalidField(_) => 0x80000008,
        ProtocolError::Base64(_) => 0x80000009,
        _ => 0x80000001,
    }
}
unsafe fn export(bytes: &[u8], output: *mut u8, capacity: usize) -> u64 {
    if bytes.len() > capacity { return 0x80000002; }
    std::ptr::copy_nonoverlapping(bytes.as_ptr(), output, bytes.len());
    bytes.len() as u64
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_envelope_original(
    pointer: *const u8, size: usize, limit: usize, mode: u32,
    output: *mut u8, capacity: usize,
) -> u64 {
    let bytes = source(pointer, size);
    let result = if mode == 0 { original::Envelope::parse(bytes) }
        else { original::Envelope::parse_with_limit(bytes, limit) };
    match result {
        Ok(value) => export(&serde_json::to_vec(&value).unwrap(), output, capacity),
        Err(error) => status(&error),
    }
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_envelope_value_original(
    pointer: *const u8, size: usize, output: *mut u8, capacity: usize,
) -> u64 {
    match serde_json::from_slice::<serde_json::Value>(source(pointer, size)) {
        Ok(value) => export(&serde_json::to_vec(&value).unwrap(), output, capacity),
        Err(_) => 0x80000001,
    }
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_envelope_original_explain(
    pointer: *const u8, size: usize, limit: usize,
    output: *mut u8, capacity: usize,
) -> u64 {
    match original::Envelope::parse_with_limit(source(pointer, size), limit) {
        Ok(_) => 0,
        Err(error) => export(format!("{:?}", error).as_bytes(), output, capacity),
    }
}


#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_client_original(
    pointer: *const u8, size: usize, limit: usize,
    output: *mut u8, capacity: usize,
) -> u64 {
    let result = original::Envelope::parse_with_limit(source(pointer, size), limit)
        .and_then(|envelope| envelope.client_command());
    match result {
        Ok(command) => export(&serde_json::to_vec(&command).unwrap(), output, capacity),
        Err(error) => status(&error),
    }
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_client_original_explain(
    pointer: *const u8, size: usize,
    output: *mut u8, capacity: usize,
) -> u64 {
    let result = original::Envelope::parse(source(pointer, size))
        .and_then(|envelope| envelope.client_command());
    match result {
        Ok(_) => 0,
        Err(error) => export(format!("{:?}", error).as_bytes(), output, capacity),
    }
}
