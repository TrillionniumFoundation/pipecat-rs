//! Test-only access to the actual pinned serde_json Value implementation.
use std::{fmt, ptr, slice, str};
use serde_core::de::{Deserializer as _, MapAccess, Visitor};
use serde_json::Value;
const INVALID: u64 = 0x80000001;
const CAPACITY: u64 = 0x80000002;
const DEPTH: u64 = 0x80000003;
const RANGE: u64 = 0x80000004;
const MISSING: u64 = 0x80000005;
const TYPE: u64 = 0x80000006;

unsafe fn input<'a>(source: *const u8, length: usize) -> &'a [u8] {
    if length == 0 { &[] } else { slice::from_raw_parts(source, length) }
}
unsafe fn publish(data: &[u8], target: *mut u8, capacity: usize) -> u64 {
    if data.len() > capacity { return CAPACITY; }
    if !data.is_empty() { ptr::copy_nonoverlapping(data.as_ptr(), target, data.len()); }
    data.len() as u64
}
fn error_code(error: serde_json::Error) -> u64 {
    let message = error.to_string();
    if message.starts_with("number out of range") { RANGE }
    else if message.starts_with("recursion limit exceeded") { DEPTH }
    else { INVALID }
}

#[no_mangle]
pub unsafe extern "C" fn pc_serde_json_access(operation: u32,
    source: *const u8, length: usize, key: *const u8, key_length: usize,
    index: u64, target: *mut u8, capacity: usize) -> u64 {
    let value: Value = match serde_json::from_slice(input(source, length)) {
        Ok(value) => value,
        Err(error) => return error_code(error),
    };
    if operation == 2 {
        return match value.as_u64() {
            Some(number) => publish(&number.to_le_bytes(), target, capacity),
            None => TYPE,
        };
    }
    if operation == 3 {
        return match value.as_i64() {
            Some(number) => publish(&(number as u64).to_le_bytes(), target, capacity),
            None => TYPE,
        };
    }
    let selected = match operation {
        0 => {
            let key = match str::from_utf8(input(key, key_length)) {
                Ok(key) => key,
                Err(_) => return INVALID,
            };
            match value.as_object() {
                Some(object) => match object.get(key) { Some(value) => value, None => return MISSING },
                None => return TYPE,
            }
        }
        1 => match value.as_array() {
            Some(array) => match array.get(index as usize) { Some(value) => value, None => return MISSING },
            None => return TYPE,
        },
        4 => &value,
        _ => return INVALID,
    };
    match serde_json::to_vec(selected) {
        Ok(data) => publish(&data, target, capacity),
        Err(_) => INVALID,
    }
}

struct KeyCounter<'a> { key: &'a str }
impl<'de, 'a> Visitor<'de> for KeyCounter<'a> {
    type Value = u64;
    fn expecting(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        formatter.write_str("an object")
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<u64, A::Error> {
        let mut count = 0;
        while let Some(key) = map.next_key::<String>()? {
            let _: Value = map.next_value()?;
            if key == self.key { count += 1; }
        }
        Ok(count)
    }
}

#[no_mangle]
pub unsafe extern "C" fn pc_serde_json_key_count(source: *const u8, length: usize,
                                                 key: *const u8, key_length: usize) -> u64 {
    let data = input(source, length);
    let value: Value = match serde_json::from_slice(data) {
        Ok(value) => value,
        Err(error) => return error_code(error),
    };
    let key = match str::from_utf8(input(key, key_length)) {
        Ok(key) => key,
        Err(_) => return INVALID,
    };
    if !value.is_object() { return TYPE; }
    let mut parser = serde_json::Deserializer::from_slice(data);
    match (&mut parser).deserialize_map(KeyCounter { key }) {
        Ok(count) => match parser.end() { Ok(()) => count, Err(error) => error_code(error) },
        Err(error) => error_code(error),
    }
}

