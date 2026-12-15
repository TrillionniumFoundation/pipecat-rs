//! Test-only transport: invoke the unchanged complete original text crate.
use pipecat_text::word_timestamp_utils::merge_punct_tokens;
use serde_json::{json, Value};

fn observe(value: &Value) -> Result<Value, String> {
    let rows = value.get("tokens").and_then(Value::as_array).ok_or("tokens must be an array")?;
    let mut input: Vec<(String, f64)> = Vec::with_capacity(rows.len());
    for row in rows {
        let text = row.get("text").and_then(Value::as_str).ok_or("token text must be a string")?;
        let bits = row.get("timestamp_bits").and_then(Value::as_u64).ok_or("timestamp_bits must be u64")?;
        input.push((text.to_owned(), f64::from_bits(bits)));
    }
    // No merge, category, markup, or trimming algorithm is reproduced here.
    let merged = merge_punct_tokens(&input);
    let words: Vec<Value> = merged.into_iter().map(|(text, timestamp)|
        json!({"text":text,"timestamp_bits":timestamp.to_bits()})).collect();
    Ok(json!({"ok":true,"input_tokens":input.len(),"words":words}))
}

#[no_mangle]
pub unsafe extern "C" fn oracle_word_timestamps(source:*const u8,length:u64,output:*mut u8,capacity:u64)->u64 {
    const LIMIT:u64=64*1024*1024;
    if length>LIMIT||(length!=0&&source.is_null()){return u64::MAX;}
    let input=if length==0{&[][..]}else{std::slice::from_raw_parts(source,length as usize)};
    let result=serde_json::from_slice::<Value>(input).map_err(|e|e.to_string()).and_then(|v|observe(&v))
        .unwrap_or_else(|error|json!({"input_error":error}));
    let bytes=serde_json::to_vec(&result).unwrap();
    if bytes.len() as u64>LIMIT{return u64::MAX;}
    if !output.is_null(){
        if capacity<bytes.len() as u64{return u64::MAX-1;}
        std::ptr::copy_nonoverlapping(bytes.as_ptr(),output,bytes.len());
    }
    bytes.len() as u64
}
