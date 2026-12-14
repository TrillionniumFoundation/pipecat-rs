//! Test-only bridge to serde_json's real string formatter and String decoder.
//! Caller supplies live, separate buffers; this is never linked into HIA.
use std::{ptr, slice, str};

const INVALID: u64 = 0x80000001;
const CAPACITY: u64 = 0x80000002;

unsafe fn input<'a>(source: *const u8, length: usize) -> &'a [u8] {
    if length == 0 { &[] } else { slice::from_raw_parts(source, length) }
}

unsafe fn publish(value: Vec<u8>, target: *mut u8, capacity: usize) -> u64 {
    if value.len() > capacity { return CAPACITY; }
    if !value.is_empty() { ptr::copy_nonoverlapping(value.as_ptr(), target, value.len()); }
    value.len() as u64
}

#[no_mangle]
pub unsafe extern "C" fn pc_serde_json_quote(source: *const u8, length: usize,
                                             target: *mut u8, capacity: usize) -> u64 {
    let text = match str::from_utf8(input(source, length)) {
        Ok(text) => text,
        Err(_) => return INVALID,
    };
    match serde_json::to_vec(text) {
        Ok(value) => publish(value, target, capacity),
        Err(_) => INVALID,
    }
}

#[no_mangle]
pub unsafe extern "C" fn pc_serde_json_unquote(source: *const u8, length: usize,
                                               target: *mut u8, capacity: usize) -> u64 {
    let data = input(source, length);
    // The HIA API consumes an exact string token, so exclude outer whitespace
    // that serde_json::from_slice would otherwise permit around a document.
    if data.len() < 2 || data.first() != Some(&b'"') || data.last() != Some(&b'"') {
        return INVALID;
    }
    match serde_json::from_slice::<String>(data) {
        Ok(value) => publish(value.into_bytes(), target, capacity),
        Err(_) => INVALID,
    }
}
