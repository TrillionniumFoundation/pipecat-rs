// Test-only ABI adapters for exact source-extracted authentication primitives.
use std::{slice, str};
const INVALID: u32 = 0x8000_0001;
const SMALL: u32 = 0x8000_0002;
unsafe fn text<'a>(ptr: *const u8, len: u64) -> Result<&'a str, u32> {
    str::from_utf8(slice::from_raw_parts(ptr, len as usize)).map_err(|_| INVALID)
}
fn encoded_result(value: &str, dst: *mut u8, capacity: u64) -> u32 {
    if (capacity as usize) < value.len() { return SMALL; }
    unsafe { slice::from_raw_parts_mut(dst, capacity as usize)[..value.len()].copy_from_slice(value.as_bytes()); }
    value.len() as u32
}
#[no_mangle]
pub unsafe extern "C" fn aws_auth_oracle_region(ptr: *const u8, len: u64) -> u32 {
    match text(ptr, len) { Ok(v) if region(v).is_ok() => 0, _ => INVALID }
}
#[no_mangle]
pub unsafe extern "C" fn aws_auth_oracle_names(
    ptr: *const u8, len: u64, service: *const u8, service_len: u64,
) -> u32 {
    match (text(ptr, len), text(service, service_len)) {
        (Ok(r), Ok(s)) if region_validate_service(r, s).is_ok() => 0, _ => INVALID,
    }
}
#[no_mangle]
pub unsafe extern "C" fn aws_auth_oracle_date(ptr: *const u8, len: u64) -> u32 {
    match text(ptr, len) { Ok(v) if date(v).is_ok() => 0, _ => INVALID }
}
#[no_mangle]
pub unsafe extern "C" fn aws_auth_oracle_credentials(
    access: *const u8, access_len: u64, secret: *const u8, secret_len: u64,
    token: *const u8, token_len: u64, token_present: u32,
) -> u32 {
    if token_present > 1 || token_present == 0 && token_len != 0 { return INVALID; }
    let access = match text(access, access_len) { Ok(v) => v, Err(e) => return e };
    let secret = match text(secret, secret_len) { Ok(v) => v, Err(e) => return e };
    let token = if token_present == 1 {
        match text(token, token_len) { Ok(v) => Some(v.to_owned()), Err(e) => return e }
    } else { None };
    if AwsCredentials::new(access, secret, token).is_ok() { 0 } else { INVALID }
}
#[no_mangle]
pub unsafe extern "C" fn aws_auth_oracle_domain(
    ptr: *const u8, len: u64, dst: *mut u8, capacity: u64,
) -> u32 {
    match text(ptr, len) { Ok(v) => encoded_result(domain(v), dst, capacity), Err(e) => e }
}
#[no_mangle]
pub unsafe extern "C" fn aws_auth_oracle_encode(
    ptr: *const u8, len: u64, double_equals: u32, dst: *mut u8, capacity: u64,
) -> u32 {
    if double_equals > 1 { return INVALID; }
    match text(ptr, len) { Ok(v) => encoded_result(&encode(v, double_equals == 1), dst, capacity), Err(e) => e }
}

fn query_inputs(descriptors: &[u8], strings: &[u8])
    -> Result<std::collections::BTreeMap<String, String>, u32> {
    if descriptors.len() % 32 != 0 { return Err(INVALID); }
    if descriptors.len() / 32 > 128 { return Err(0x8000_0003); }
    let mut result = std::collections::BTreeMap::new();
    for row in descriptors.chunks_exact(32) {
        let mut fields = row.chunks_exact(8).map(|v| u64::from_le_bytes(v.try_into().unwrap()) as usize);
        let n = fields.next().unwrap(); let nl = fields.next().unwrap();
        let v = fields.next().unwrap(); let vl = fields.next().unwrap();
        let name = strings.get(n..n.checked_add(nl).ok_or(INVALID)?).ok_or(INVALID)?;
        let value = strings.get(v..v.checked_add(vl).ok_or(INVALID)?).ok_or(INVALID)?;
        let name = str::from_utf8(name).map_err(|_| INVALID)?;
        let value = str::from_utf8(value).map_err(|_| INVALID)?;
        if result.insert(name.to_owned(), value.to_owned()).is_some() { return Err(INVALID); }
    }
    Ok(result)
}
#[no_mangle]
pub unsafe extern "C" fn aws_auth_oracle_query(
    ptr: *const u8, len: u64, strings: *const u8, size: u64, dst: *mut u8, capacity: u64,
) -> u32 {
    let descriptors = slice::from_raw_parts(ptr, len as usize);
    let strings = slice::from_raw_parts(strings, size as usize);
    match query_inputs(descriptors, strings) {
        Ok(params) => encoded_result(&query_text(&params), dst, capacity), Err(e) => e,
    }
}
