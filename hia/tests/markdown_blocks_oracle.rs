//! Test-only calls to the unchanged public MarkdownTextFilter methods.
use pipecat_text::MarkdownTextFilter;
use serde_json::{json, Value};

fn observe(raw: &[u8]) -> Result<Value, ()> {
    let value: Value = serde_json::from_slice(raw).map_err(|_| ())?;
    let ops = value.get("ops").and_then(Value::as_array).ok_or(())?;
    let mut filter = MarkdownTextFilter::default();
    let mut output = Vec::with_capacity(ops.len());
    let mut counts = [0u64; 4];
    for op in ops {
        let fields = op.as_array().ok_or(())?;
        let name = fields.first().and_then(Value::as_str).ok_or(())?;
        let result = match name {
            "code" | "tables" => {
                if fields.len() != 2 { return Err(()); }
                let text = fields[1].as_str().ok_or(())?;
                if name == "code" {
                    counts[0] += 1;
                    Value::String(filter.remove_code_blocks(text))
                } else {
                    counts[1] += 1;
                    Value::String(filter.remove_tables(text))
                }
            }
            "interrupt" => {
                if fields.len() != 1 { return Err(()); }
                counts[2] += 1;
                filter.handle_interruption();
                Value::Null
            }
            "reset" => {
                if fields.len() != 1 { return Err(()); }
                counts[3] += 1;
                filter.reset_interruption();
                Value::Null
            }
            _ => return Err(()),
        };
        output.push(result);
    }
    Ok(json!({"ok":true,"outputs":output,"execution":{
        "code_calls":counts[0],"table_calls":counts[1],
        "interrupt_calls":counts[2],"reset_calls":counts[3]}}))
}

#[no_mangle]
pub unsafe extern "C" fn oracle_markdown_blocks(
    input: *const u8, length: u64, output: *mut u8, capacity: u64,
) -> u64 {
    if length > 16 * 1024 * 1024 || (input.is_null() && length != 0) { return u64::MAX; }
    let raw = if length == 0 { &[] } else { std::slice::from_raw_parts(input, length as usize) };
    let value = match observe(raw) { Ok(value) => value, Err(()) => return u64::MAX };
    let bytes = serde_json::to_vec(&value).expect("public string result serializes");
    let needed = bytes.len() as u64;
    if !output.is_null() && capacity >= needed {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), output, bytes.len());
    }
    needed
}
