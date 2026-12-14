//! Test-only FFI adapter around the unmodified original EventStream source.
use std::{collections::BTreeMap, slice, str};
#[derive(Debug)]
pub enum AwsError { Protocol(&'static str), TooLarge }
#[path = "original_eventstream.rs"]
mod original;
const INVALID: u32 = 0x8000_0001;
const SMALL: u32 = 0x8000_0002;
const LARGE: u32 = 0x8000_0003;
fn status(error: AwsError) -> u32 {
    match error { AwsError::TooLarge => LARGE, AwsError::Protocol(_) => INVALID }
}
fn word(out: &mut [u8], at: usize, value: u64) {
    out[at..at + 8].copy_from_slice(&value.to_le_bytes());
}
unsafe fn input<'a>(ptr: *const u8, len: u64) -> &'a [u8] {
    slice::from_raw_parts(ptr, len as usize)
}
#[no_mangle]
pub unsafe extern "C" fn aws_oracle_decode(
    ptr: *const u8, len: u64, max: u64, dst: *mut u8, capacity: u64,
) -> u32 {
    let source = input(ptr, len);
    let event = match original::decode(source, max as usize) {
        Ok(v) => v, Err(e) => return status(e),
    };
    let count = event.headers.len();
    if (capacity as usize) < 32 + count * 48 { return SMALL; }
    // Recover locations only after the original implementation accepts all bytes.
    // These locations adapt its borrowed map/values to the HIA descriptor ABI.
    let mut positions = BTreeMap::new();
    let end = 12 + u32::from_be_bytes(source[4..8].try_into().unwrap()) as usize;
    let mut at = 12;
    while at < end {
        let n = source[at] as usize;
        let name = str::from_utf8(&source[at + 1..at + 1 + n]).unwrap();
        at += 1 + n;
        let kind = source[at]; at += 1;
        let size = match kind {
            0 | 1 => 0, 2 => 1, 3 => 2, 4 => 4, 5 | 8 => 8, 9 => 16,
            6 | 7 => {
                let size = u16::from_be_bytes(source[at..at + 2].try_into().unwrap()) as usize;
                at += 2; size
            },
            _ => unreachable!(),
        };
        positions.insert(name, (kind, at, size)); at += size;
    }
    let out = slice::from_raw_parts_mut(dst, capacity as usize);
    word(out, 0, count as u64);
    word(out, 8, (event.payload.as_ptr() as usize - ptr as usize) as u64);
    word(out, 16, event.payload.len() as u64); word(out, 24, len);
    for (i, (name, value)) in event.headers.iter().enumerate() {
        let &(kind, value_at, width) = positions.get(name).unwrap();
        use original::HeaderValue::*;
        let scalar = match value {
            Bool(v) => u64::from(*v), Byte(v) => *v as u64, Short(v) => *v as u64,
            Integer(v) => *v as u64, Long(v) | Timestamp(v) => *v as u64,
            Bytes(_) | String(_) | Uuid(_) => 0,
        };
        let row = [(name.as_ptr() as usize - ptr as usize) as u64, name.len() as u64,
                   kind as u64, value_at as u64, width as u64, scalar];
        for (j, value) in row.into_iter().enumerate() { word(out, 32 + i * 48 + j * 8, value); }
    }
    count as u32
}
#[no_mangle]
pub unsafe extern "C" fn aws_oracle_prelude(
    ptr: *const u8, len: u64, max: u64, dst: *mut u8, capacity: u64,
) -> u32 {
    let source = input(ptr, len);
    let total = match original::validate_prelude(source, max as usize) {
        Ok(v) => v, Err(e) => return status(e),
    };
    if capacity < 16 { return SMALL; }
    let out = slice::from_raw_parts_mut(dst, capacity as usize);
    word(out, 0, total as u64);
    word(out, 8, u32::from_be_bytes(source[4..8].try_into().unwrap()) as u64);
    0
}
fn borrowed_string<'a>(strings: &'a [u8], at: u64, size: u64) -> Result<&'a str, u32> {
    let end = at.checked_add(size).ok_or(INVALID)?;
    let bytes = strings.get(at as usize..end as usize).ok_or(INVALID)?;
    str::from_utf8(bytes).map_err(|_| INVALID)
}
#[no_mangle]
pub unsafe extern "C" fn aws_oracle_encode(
    descriptors: *const u8, descriptor_len: u64,
    strings: *const u8, string_len: u64, payload: *const u8, payload_len: u64,
    max: u64, dst: *mut u8, capacity: u64,
) -> u32 {
    let descriptors = input(descriptors, descriptor_len);
    if descriptors.len() % 32 != 0 { return INVALID; }
    if descriptors.len() / 32 > 128 { return LARGE; }
    let strings = input(strings, string_len);
    let payload = input(payload, payload_len);
    let mut pairs = Vec::new();
    for row in descriptors.chunks_exact(32) {
        let values: Vec<u64> = row.chunks_exact(8)
            .map(|v| u64::from_le_bytes(v.try_into().unwrap())).collect();
        if values[1] == 0 || values[1] > 255 || values[3] > 65535 { return INVALID; }
        let name = match borrowed_string(strings, values[0], values[1]) { Ok(v) => v, Err(e) => return e };
        let value = match borrowed_string(strings, values[2], values[3]) { Ok(v) => v, Err(e) => return e };
        pairs.push((name, value));
        // Preserve original per-header error precedence before inspecting later rows.
        if let Err(e) = original::encode(&pairs, payload, max as usize) { return status(e); }
    }
    let encoded = match original::encode(&pairs, payload, max as usize) {
        Ok(v) => v, Err(e) => return status(e),
    };
    if (capacity as usize) < encoded.len() { return SMALL; }
    slice::from_raw_parts_mut(dst, capacity as usize)[..encoded.len()].copy_from_slice(&encoded);
    encoded.len() as u32
}
