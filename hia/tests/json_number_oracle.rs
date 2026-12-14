//! Test-only observations from the actual pinned serde_json::Value/Number.
use std::{ptr, slice};
use serde_json::Value;

const INVALID: u64 = 0x80000001;
const CAPACITY: u64 = 0x80000002;
const DEPTH: u64 = 0x80000003;
const RANGE: u64 = 0x80000004;
const TYPE: u64 = 0x80000006;

fn status(error: serde_json::Error) -> u64 {
    let text = error.to_string();
    if text.starts_with("number out of range") { RANGE }
    else if text.starts_with("recursion limit exceeded") { DEPTH }
    else { INVALID }
}

fn whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

#[no_mangle]
pub unsafe extern "C" fn pc_serde_json_number(
    source: *const u8, length: usize, start: usize, stop: usize,
    output: *mut u8, capacity: usize,
) -> u64 {
    if start > stop || stop > length { return INVALID; }
    let all = if length == 0 { &[] } else { slice::from_raw_parts(source, length) };
    let value: Value = match serde_json::from_slice(&all[start..stop]) {
        Ok(value) => value,
        Err(error) => return status(error),
    };
    let number = match value.as_number() {
        Some(number) => number,
        None => return TYPE,
    };
    let kind = if number.is_u64() { 1 }
        else if number.is_i64() { 2 } else { 3 };
    let unsigned = number.as_u64();
    let signed = number.as_i64();
    let floating = number.as_f64().expect("default Number is finite");
    let stored = match kind {
        1 => unsigned.unwrap(),
        2 => signed.unwrap() as u64,
        _ => floating.to_bits(),
    };
    let mut begin = start;
    let mut end = stop;
    while begin < end && whitespace(all[begin]) { begin += 1; }
    while end > begin && whitespace(all[end-1]) { end -= 1; }
    let flags = (number.is_u64() as u64)
        | ((number.is_i64() as u64) << 1) | ((number.is_f64() as u64) << 2);
    let words = [kind, stored, floating.to_bits(), begin as u64, (end-begin) as u64,
                 flags, unsigned.unwrap_or(0), signed.unwrap_or(0) as u64];
    if capacity < 64 { return CAPACITY; }
    for (index, word) in words.iter().enumerate() {
        ptr::copy_nonoverlapping(word.to_le_bytes().as_ptr(), output.add(index*8), 8);
    }
    0
}

#[no_mangle]
pub unsafe extern "C" fn pc_serde_json_number_mxcsr() -> u32 {
    let mut value: u32 = 0;
    core::arch::asm!("stmxcsr [{address}]", address = in(reg) &mut value,
                     options(nostack, preserves_flags));
    value
}

