//! Test-only transport around three complete, unchanged original Rust modules.
mod alnum_utils;
mod markup_utils;
mod unicode_categories;
const EXTENT: usize = 1 << 20;
const UTF8: u32 = 0x80000001;
const SMALL: u32 = 0x80000002;
const PROFILE: u32 = 0x80000003;
const ARGUMENT: u32 = 0x80000004;

fn scalar_record(cp: u32) -> Result<[u32; 4], u32> {
    let Some(c) = char::from_u32(cp) else { return Ok([u32::MAX; 4]); };
    let source = c.to_string();
    let matching = alnum_utils::fold_for_matching(&source);
    let filtered = alnum_utils::alnum_only(&source);
    let typography = alnum_utils::fold_typography(&source);
    let one = |value: &str, empty: bool| -> Result<u32, u32> {
        let mut chars = value.chars();
        let first = chars.next();
        if chars.next().is_some() || (!empty && first.is_none()) { return Err(ARGUMENT); }
        Ok(first.map_or(u32::MAX, |c| c as u32))
    };
    let flags = u32::from(unicode_categories::is_letter(c))
        | (u32::from(unicode_categories::is_number(c)) << 1)
        | (u32::from(unicode_categories::is_punctuation(c)) << 2)
        | (u32::from(alnum_utils::is_whitespace(c)) << 3);
    Ok([flags, one(&matching, false)?, one(&filtered, true)?, one(&typography, false)?])
}

#[no_mangle]
pub extern "C" fn oracle_alnum_rust_unicode_version() -> u32 {
    let (a,b,c) = char::UNICODE_VERSION;
    u32::from(a)*10000 + u32::from(b)*100 + u32::from(c)
}
#[no_mangle]
pub extern "C" fn oracle_alnum_nfd_unicode_version() -> u32 {
    let (a,b,c) = unicode_normalization::UNICODE_VERSION;
    u32::from(a)*10000 + u32::from(b)*100 + u32::from(c)
}
#[no_mangle]
pub unsafe extern "C" fn oracle_alnum_scalars(
    start: u32, count: u32, output: *mut u8, capacity: usize,
) -> u32 {
    if count > 65536 || u64::from(start)+u64::from(count) > 0x110000 {
        return ARGUMENT;
    }
    let needed = count as usize * 16;
    if capacity > EXTENT { return PROFILE; }
    if needed > capacity { return SMALL; }
    if needed != 0 && output.is_null() { return ARGUMENT; }
    let mut bytes = Vec::with_capacity(needed);
    for cp in start..start+count {
        let row = match scalar_record(cp) { Ok(row) => row, Err(e) => return e };
        for value in row { bytes.extend_from_slice(&value.to_le_bytes()); }
    }
    if needed != 0 { std::ptr::copy_nonoverlapping(bytes.as_ptr(),output,needed); }
    needed as u32
}
#[no_mangle]
pub unsafe extern "C" fn oracle_alnum_text(
    operation: u32, source: *const u8, size: usize, start: usize, amount: usize,
    output: *mut u8, capacity: usize,
) -> u32 {
    if size > EXTENT || capacity > EXTENT { return PROFILE; }
    if size != 0 && source.is_null() { return ARGUMENT; }
    let raw = if size == 0 { &[] } else { std::slice::from_raw_parts(source,size) };
    let text = match std::str::from_utf8(raw) { Ok(text) => text, Err(_) => return UTF8 };
    let (result, data) = match operation {
        0 => { let data=alnum_utils::strip_trailing_punctuation(text).into_bytes(); (data.len() as u32,data) },
        1 => { let data=alnum_utils::fold_typography(text).into_bytes(); (data.len() as u32,data) },
        2 => { let data=alnum_utils::fold_for_matching(text).into_bytes(); (data.len() as u32,data) },
        3 => { let data=alnum_utils::alnum_only(text).into_bytes(); (data.len() as u32,data) },
        4 => return u32::from(alnum_utils::has_alnum(text)),
        5 => (0, (alnum_utils::advance_by_chars(text,start,amount) as u64).to_le_bytes().to_vec()),
        6 => (0, (alnum_utils::advance_by_alnums(text,start,amount) as u64).to_le_bytes().to_vec()),
        _ => return ARGUMENT,
    };
    if data.len() > EXTENT { return PROFILE; }
    if data.len() > capacity { return SMALL; }
    if !data.is_empty() {
        if output.is_null() { return ARGUMENT; }
        std::ptr::copy_nonoverlapping(data.as_ptr(),output,data.len());
    }
    result
}
