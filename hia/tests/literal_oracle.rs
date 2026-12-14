//! Test-only FFI for exact original string.rs declarations and functions.
#![allow(dead_code)]
include!(env!("PIPECAT_LITERAL_SOURCE"));
const UTF8: u32 = 0x80000001;
const FORMAT: u32 = 0x80000002;
const RANGE: u32 = 0x80000003;
const CAPACITY: u32 = 0x80000005;
const STATE: u32 = 0x80000006;
const SCALAR: u32 = 0x80000007;
unsafe fn bytes<'a>(p: *const u8, n: usize) -> &'a [u8] {
    if n == 0 { &[] } else { std::slice::from_raw_parts(p, n) }
}
fn text(b: &[u8]) -> Result<&str, u32> { std::str::from_utf8(b).map_err(|_| UTF8) }
fn field(b: &[u8], i: usize) -> usize { u32::from_le_bytes(b[i..i+4].try_into().unwrap()) as usize }
fn reference<'a>(pool: &'a [u8], record: &[u8], i: usize) -> Result<&'a str, u32> {
    let at = field(record, i);
    let stop = at.checked_add(field(record, i+4)).ok_or(RANGE)?;
    text(pool.get(at..stop).ok_or(RANGE)?)
}
macro_rules! checked { ($e:expr) => { match $e { Ok(v) => v, Err(e) => return e } } }
#[no_mangle]
pub unsafe extern "C" fn oracle_literal_longest(
    source: *const u8, source_len: usize, pool: *const u8, pool_len: usize,
    records: *const u8, records_len: usize) -> u32 {
    let source = checked!(text(bytes(source, source_len)));
    let pool = bytes(pool, pool_len);
    let records = bytes(records, records_len);
    if records.len() % 8 != 0 { return FORMAT; }
    let candidates: Vec<&str> = checked!(records.chunks_exact(8).map(|r| reference(pool,r,0)).collect());
    longest_trailing_partial_match(source, &candidates) as u32
}
#[no_mangle]
pub unsafe extern "C" fn oracle_literal_tags(
    source: *const u8, source_len: usize, pool: *const u8, pool_len: usize,
    records: *const u8, records_len: usize, current_tag: u32, current_index: u64,
    output: *mut u8, capacity: usize) -> u32 {
    let source = checked!(text(bytes(source, source_len)));
    let pool = bytes(pool, pool_len);
    let records = bytes(records, records_len);
    if records.len() % 16 != 0 { return FORMAT; }
    let tags: Vec<StartEndTags> = checked!(records.chunks_exact(16).map(|r| {
        Ok((reference(pool,r,0)?.to_owned(),reference(pool,r,8)?.to_owned()))
    }).collect::<Result<_,u32>>());
    let current = if current_tag == u32::MAX { None } else {
        if current_tag as usize >= tags.len() { return STATE; }
        Some(current_tag as usize)
    };
    let (tag,index) = parse_start_end_tags(source,&tags,current,current_index as usize);
    if capacity < 16 { return CAPACITY; }
    let dst = std::slice::from_raw_parts_mut(output,capacity);
    dst[..4].copy_from_slice(&tag.map_or(u32::MAX,|i|i as u32).to_le_bytes());
    dst[4..8].fill(0);
    dst[8..16].copy_from_slice(&(index as u64).to_le_bytes());
    0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_literal_concat(
    pool: *const u8, pool_len: usize, records: *const u8, records_len: usize,
    output: *mut u8, capacity: usize) -> u32 {
    let pool = bytes(pool,pool_len);
    let records = bytes(records,records_len);
    if records.len() % 12 != 0 { return FORMAT; }
    let parts: Vec<TextPartForConcatenation> = checked!(records.chunks_exact(12).map(|r| {
        let flag = field(r,8);
        if flag > 1 { return Err(FORMAT); }
        Ok(TextPartForConcatenation { text:reference(pool,r,0)?.to_owned(),
            includes_inter_part_spaces:flag != 0 })
    }).collect::<Result<_,u32>>());
    let joined = concatenate_aggregated_text(&parts);
    if joined.len() > capacity { return CAPACITY; }
    if !joined.is_empty() { std::slice::from_raw_parts_mut(output,capacity)[..joined.len()].copy_from_slice(joined.as_bytes()); }
    joined.len() as u32
}
#[no_mangle]
pub extern "C" fn oracle_literal_ending(cp: u32) -> u32 {
    char::from_u32(cp).map_or(SCALAR, |c|is_sentence_ending(c) as u32)
}
#[no_mangle]
pub extern "C" fn oracle_literal_whitespace(cp: u32) -> u32 {
    char::from_u32(cp).map_or(SCALAR, |c|c.is_whitespace() as u32)
}
