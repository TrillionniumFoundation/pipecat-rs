//! Test-only bridge to the unchanged, pinned upstream serde_json::Value parser.
//! This library is never linked into a HIA build or used by its runtime.
use std::slice;

#[no_mangle]
pub unsafe extern "C" fn pc_serde_json_accept(source: *const u8, length: usize) -> u32 {
    let data = if length == 0 { &[] } else { slice::from_raw_parts(source, length) };
    match serde_json::from_slice::<serde_json::Value>(data) {
        Ok(_) => 0,
        Err(error) => {
            let message = error.to_string();
            if message.starts_with("number out of range") { 4 }
            else if message.starts_with("recursion limit exceeded") { 3 }
            else { 1 }
        }
    }
}
