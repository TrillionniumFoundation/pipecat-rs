//! Test-only bridge; the original markup module is copied byte for byte.
mod original;
mod alnum_utils {
    pub fn is_whitespace(c: char) -> bool {
        c.is_whitespace() || ('\u{1c}'..='\u{1f}').contains(&c)
    }
}

#[no_mangle]
pub unsafe extern "C" fn pc_markup_oracle(
    operation: u32, source: *const u8, size: usize, amount: usize,
    output: *mut u8, capacity: usize,
) -> u64 {
    let bytes = if size == 0 { &[] } else { std::slice::from_raw_parts(source, size) };
    let text = match std::str::from_utf8(bytes) {
        Ok(value) => value,
        Err(_) => return 0x80000001,
    };
    let (result, data) = match operation {
        0 => {
            let value = original::strip_markup(text).into_bytes();
            (value.len(), value)
        }
        1 => {
            let value = original::strip_complete_markup(text).into_bytes();
            (value.len(), value)
        }
        2 => return original::raw_offset_after_clean_chars(text, amount) as u64,
        3 => {
            let runs = original::split_markup_runs(text);
            let count = runs.len();
            let mut descriptors = Vec::with_capacity(count * 16);
            let mut offset = 0_u64;
            for run in runs {
                descriptors.extend_from_slice(&offset.to_le_bytes());
                descriptors.extend_from_slice(&(run.len() as u64).to_le_bytes());
                offset += run.len() as u64;
            }
            (count, descriptors)
        }
        4 => return text.chars().count() as u64,
        5 => return text.char_indices().nth(amount).map_or(size, |(at, _)| at) as u64,
        _ => return 0x80000001,
    };
    if data.len() > capacity { return 0x80000002; }
    if !data.is_empty() {
        std::ptr::copy_nonoverlapping(data.as_ptr(), output, data.len());
    }
    result as u64
}
