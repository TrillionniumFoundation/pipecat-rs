//! Test-only C transport for complete unchanged original audio modules.
use crate::dtmf::KeypadEntry;
use crate::{dtmf, AudioError};
const KEY: u32 = 0x80000001;
const SMALL: u32 = 0x80000002;
const RATE: u32 = 0x80000003;
const AMPLITUDE: u32 = 0x80000004;
const NYQUIST: u32 = 0x80000005;
const PROFILE: u32 = 0x80000006;
const LENGTH: u32 = 0x80000007;
const UTF8: u32 = 0x80000008;
fn error(value: AudioError) -> u32 {
    match value {
        AudioError::InvalidSampleRate => RATE,
        AudioError::InvalidKeypadEntry(_) => KEY,
        AudioError::InvalidParameter("DTMF amplitude must be finite and in 0..=1") => AMPLITUDE,
        AudioError::InvalidParameter("sample rate must exceed twice the highest DTMF frequency") => NYQUIST,
        AudioError::InvalidParameter("DTMF entry must contain one character") => LENGTH,
        AudioError::SizeOverflow => PROFILE,
        _ => 0x80000009,
    }
}
fn key(index: u32) -> Option<KeypadEntry> { KeypadEntry::ALL.get(index as usize).copied() }
fn index(value: KeypadEntry) -> u32 {
    KeypadEntry::ALL.iter().position(|v| *v == value).unwrap() as u32
}
unsafe fn bytes<'a>(pointer: *const u8, length: usize) -> &'a [u8] {
    if length == 0 { &[] } else { unsafe { std::slice::from_raw_parts(pointer, length) } }
}
#[no_mangle]
pub extern "C" fn oracle_dtmf_parse_char(value: u32) -> u32 {
    match char::from_u32(value).map(KeypadEntry::try_from) {
        Some(Ok(value)) => index(value), Some(Err(e)) => error(e), None => KEY,
    }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_dtmf_parse(pointer: *const u8, length: usize) -> u32 {
    let text = match std::str::from_utf8(unsafe { bytes(pointer, length) }) {
        Ok(value) => value, Err(_) => return UTF8,
    };
    match text.parse::<KeypadEntry>() { Ok(value) => index(value), Err(e) => error(e) }
}
#[no_mangle]
pub extern "C" fn oracle_dtmf_as_char(value: u32) -> u32 {
    key(value).map(|v| v.as_char() as u32).unwrap_or(KEY)
}
#[no_mangle]
pub extern "C" fn oracle_dtmf_low_frequency(value: u32) -> u32 {
    key(value).map(|v| v.frequencies().0).unwrap_or(KEY)
}
#[no_mangle]
pub extern "C" fn oracle_dtmf_high_frequency(value: u32) -> u32 {
    key(value).map(|v| v.frequencies().1).unwrap_or(KEY)
}
fn admission(value: u32, rate: u32, amplitude: u64) -> std::result::Result<KeypadEntry,u32> {
    let key = key(value).ok_or(KEY)?;
    // A zero duration preserves all original admission checks without allocation.
    dtmf::generate_dtmf(key, rate, 0, f64::from_bits(amplitude)).map_err(error)?;
    Ok(key)
}
#[no_mangle]
pub unsafe extern "C" fn oracle_dtmf_generated_bytes(
    value: u32, rate: u32, duration: u32, amplitude: u64, output: *mut u8, capacity: usize,
) -> u32 {
    if let Err(e) = admission(value, rate, amplitude) { return e; }
    let required = (u64::from(rate) * u64::from(duration) / 1000) * 2;
    if capacity < 8 { return SMALL; }
    unsafe { std::ptr::copy_nonoverlapping(required.to_le_bytes().as_ptr(), output, 8); }
    0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_dtmf_generate(
    value: u32, rate: u32, duration: u32, amplitude: u64, output: *mut u8, capacity: usize,
) -> u32 {
    let key = match admission(value, rate, amplitude) { Ok(k) => k, Err(e) => return e };
    let required = (u64::from(rate) * u64::from(duration) / 1000) * 2;
    if required > 1048576 { return PROFILE; }
    let pcm = match dtmf::generate_dtmf(key, rate, duration, f64::from_bits(amplitude)) {
        Ok(pcm) => pcm, Err(e) => return error(e),
    };
    if pcm.len() > capacity { return SMALL; }
    if !pcm.is_empty() {
        unsafe { std::ptr::copy_nonoverlapping(pcm.as_ptr(), output, pcm.len()); }
    }
    pcm.len() as u32
}
#[no_mangle]
pub extern "C" fn oracle_dtmf_sin(value: u64) -> u64 {
    f64::from_bits(value).sin().to_bits()
}
