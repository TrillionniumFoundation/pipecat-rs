//! Test-only transport to the complete unchanged original Bedrock adapter.
//!
//! The input is {request: CompletionRequest, streaming: bool}. Sparse settings
//! are overlaid onto the original LlmSettings::default(), never a copied policy.
//! Three optional u64 fields apply IEEE-754 bit overrides after serde admission.
//! All request policy and body conversion belong to adapter::prepare below.
use pipecat_aws_bedrock::adapter;
use pipecat_core::{LlmSettings, Setting};
use pipecat_services::CompletionRequest;
use serde_json::{json, Value};

fn request(case: &Value) -> Result<(CompletionRequest, bool), String> {
    let mut raw = case.get("request").and_then(Value::as_object).cloned()
        .ok_or_else(|| "request must be an object".to_owned())?;
    let streaming = case.get("streaming").and_then(Value::as_bool)
        .ok_or_else(|| "streaming must be a boolean".to_owned())?;
    if let Some(sparse) = raw.remove("settings") {
        let sparse = sparse.as_object()
            .ok_or_else(|| "settings must be an object".to_owned())?;
        let mut complete = serde_json::to_value(LlmSettings::default())
            .map_err(|error| error.to_string())?;
        for (key, value) in sparse {
            if key == "base" {
                let base = value.as_object()
                    .ok_or_else(|| "settings.base must be an object".to_owned())?;
                for (name, item) in base { complete["base"][name] = item.clone(); }
            } else { complete[key] = value.clone(); }
        }
        raw.insert("settings".into(), complete);
    }
    let mut request: CompletionRequest = serde_json::from_value(Value::Object(raw))
        .map_err(|error| error.to_string())?;
    for (key, target) in [
        ("request_temperature_bits", 0),
        ("settings_temperature_bits", 1),
        ("settings_top_p_bits", 2),
    ] {
        if let Some(value) = case.get(key) {
            let bits = value.as_u64().ok_or_else(|| format!("{key} must be a u64"))?;
            let value = f64::from_bits(bits);
            match target {
                0 => request.temperature = Some(value),
                1 => request.settings.temperature = Setting::Value(value),
                2 => request.settings.top_p = Setting::Value(value),
                _ => unreachable!(),
            }
        }
    }
    Ok((request, streaming))
}

fn typed(value: &Value) -> Value {
    match value {
        Value::Null => json!(["null"]),
        Value::Bool(value) => json!(["bool", value]),
        Value::String(value) => json!(["str", value]),
        Value::Number(number) => {
            if let Some(value) = number.as_u64() { json!(["u", value]) }
            else if let Some(value) = number.as_i64() { json!(["i", value.to_string()]) }
            else { json!(["f", number.as_f64().unwrap().to_bits()]) }
        }
        Value::Array(values) => json!(["arr", values.iter().map(typed).collect::<Vec<_>>()]),
        Value::Object(values) => json!(["obj", values.iter().map(|(key, value)|
            json!([key, typed(value)])).collect::<Vec<_>>()]),
    }
}

fn observe(case: &Value) -> Value {
    let (request, streaming) = match request(case) {
        Ok(request) => request,
        Err(error) => return json!({"input_error":error}),
    };
    match adapter::prepare(&request, streaming) {
        Err(error) => json!({"ok":false,"error":error.to_string()}),
        Ok(prepared) => {
            // Preserve the exact original serializer bytes as well as the Value.
            let body_json = String::from_utf8(serde_json::to_vec(&prepared.body).unwrap()).unwrap();
            json!({"ok":true,"model":prepared.model,"body":prepared.body,
                   "body_json":body_json,"body_typed":typed(&prepared.body),
                   "noop_tool":prepared.noop_tool})
        }
    }
}

#[no_mangle]
pub unsafe extern "C" fn oracle_bedrock_body(
    source: *const u8, length: u64, output: *mut u8, capacity: u64,
) -> u64 {
    const LIMIT: u64 = 64 * 1024 * 1024;
    if length > LIMIT || (length != 0 && source.is_null()) {
        return u64::MAX;
    }
    let data = if length == 0 { &[][..] }
        else { std::slice::from_raw_parts(source, length as usize) };
    let result = match serde_json::from_slice::<Value>(data) {
        Ok(case) => observe(&case),
        Err(error) => json!({"input_error":error.to_string()}),
    };
    let bytes = serde_json::to_vec(&result).unwrap();
    if bytes.len() as u64 > LIMIT { return u64::MAX; }
    if !output.is_null() {
        if capacity < bytes.len() as u64 { return u64::MAX - 1; }
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), output, bytes.len());
    }
    bytes.len() as u64
}
