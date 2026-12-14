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

unsafe fn negotiate(pointer: *const u8, size: usize, present: u32) -> Result<original::NegotiatedVersion, ()> {
    let version = match present {
        0 => None,
        1 => Some(std::str::from_utf8(source(pointer, size)).map_err(|_| ())?),
        _ => return Err(()),
    };
    Ok(original::negotiate_version(version))
}
fn fields(value: &original::NegotiatedVersion) -> [u64; 4] {
    [u64::from(value.legacy), u64::from(value.warning.is_some()),
     value.advertised.len() as u64, value.warning.as_ref().map_or(0, |s| s.len() as u64)]
}
unsafe fn metadata(value: &original::NegotiatedVersion, out: *mut u8) {
    for (i, field) in fields(value).iter().enumerate() {
        std::ptr::copy_nonoverlapping(field.to_le_bytes().as_ptr(), out.add(8 * i), 8);
    }
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_version_original_measure(
    version: *const u8, size: usize, present: u32, meta: *mut u8, meta_size: usize,
) -> u64 {
    let value = match negotiate(version, size, present) { Ok(v) => v, Err(_) => return 0x80000001 };
    if meta_size < 32 { return 0x80000002; }
    metadata(&value, meta);
    0
}
#[no_mangle]
pub unsafe extern "C" fn pc_rtvi_version_original(
    version: *const u8, size: usize, present: u32, advertised: *mut u8, advertised_size: usize,
    warning: *mut u8, warning_size: usize, meta: *mut u8, meta_size: usize,
) -> u64 {
    let value = match negotiate(version, size, present) { Ok(v) => v, Err(_) => return 0x80000001 };
    let warning_bytes = value.warning.as_deref().unwrap_or("").as_bytes();
    if meta_size < 32 || advertised_size < value.advertised.len() || warning_size < warning_bytes.len() {
        return 0x80000002;
    }
    std::ptr::copy_nonoverlapping(value.advertised.as_ptr(), advertised, value.advertised.len());
    if !warning_bytes.is_empty() {
        std::ptr::copy_nonoverlapping(warning_bytes.as_ptr(), warning, warning_bytes.len());
    }
    metadata(&value, meta);
    0
}
