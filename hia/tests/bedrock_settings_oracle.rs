//! Test-only bridge to the complete unchanged original Bedrock settings owner.
//!
//! Each line contains {"request": {...}}. Omitted sparse settings are filled
//! from the original LlmSettings::default(), including missing base fields.
//! Explicit states retain the original tagged serde representation:
//! {"state":"not_given"}, {"state":"null"}, or
//! {"state":"value","value":...}. The three optional u64 bit fields set
//! request.temperature, settings.temperature, and settings.top_p after serde
//! admission, permitting exact signed-zero, NaN, and infinity controls.
use pipecat_aws_bedrock::BedrockSettings;
use pipecat_core::{LlmSettings, Setting};
use pipecat_services::CompletionRequest;
use serde_json::{json, Value};
use std::io::{self, BufRead};

fn request(case: &Value) -> Result<CompletionRequest, String> {
    let mut raw = case
        .get("request")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| "request must be an object".to_owned())?;
    // Context does not enter BedrockSettings::resolve. The bridge supplies the
    // original default empty Context only when this irrelevant field is absent.
    raw.entry("context").or_insert_with(|| json!({}));
    if let Some(sparse) = raw.remove("settings") {
        let sparse = sparse
            .as_object()
            .ok_or_else(|| "settings must be an object".to_owned())?;
        let mut complete = serde_json::to_value(LlmSettings::default())
            .map_err(|error| error.to_string())?;
        for (key, value) in sparse {
            if key == "base" {
                let base = value
                    .as_object()
                    .ok_or_else(|| "settings.base must be an object".to_owned())?;
                for (name, item) in base {
                    complete["base"][name] = item.clone();
                }
            } else {
                complete[key] = value.clone();
            }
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
            let bits = value
                .as_u64()
                .ok_or_else(|| format!("{key} must be a u64"))?;
            let value = f64::from_bits(bits);
            match target {
                0 => request.temperature = Some(value),
                1 => request.settings.temperature = Setting::Value(value),
                2 => request.settings.top_p = Setting::Value(value),
                _ => unreachable!(),
            }
        }
    }
    Ok(request)
}

fn run(case: &Value) -> Result<Value, String> {
    let request = request(case)?;
    Ok(match BedrockSettings::resolve(&request) {
        Err(error) => json!({"ok": false, "error": error.to_string()}),
        Ok(settings) => {
            let inject_trailing_user = settings.inject_trailing_user();
            let max_tokens = settings.inference.get("maxTokens").and_then(Value::as_u64);
            let temperature_bits = settings
                .inference
                .get("temperature")
                .and_then(Value::as_f64)
                .map(f64::to_bits);
            let top_p_bits = settings
                .inference
                .get("topP")
                .and_then(Value::as_f64)
                .map(f64::to_bits);
            json!({
                "ok": true,
                "model": settings.model,
                "system_instruction": settings.system_instruction,
                "max_tokens": max_tokens,
                "temperature_bits": temperature_bits,
                "top_p_bits": top_p_bits,
                "stop_sequences": settings.inference.get("stopSequences"),
                "latency": settings.latency,
                "effort": settings.effort,
                "prompt_caching": settings.prompt_caching,
                "additional": settings.additional,
                "inject_trailing_user": inject_trailing_user,
            })
        }
    })
}

fn main() {
    for line in io::stdin().lock().lines() {
        let result = line
            .map_err(|error| error.to_string())
            .and_then(|line| {
                serde_json::from_str::<Value>(&line).map_err(|error| error.to_string())
            })
            .and_then(|case| run(&case));
        match result {
            Ok(value) => println!("{value}"),
            // Adapter input failures are distinct from original ServiceError
            // observations and cannot qualify a native settings result.
            Err(error) => println!("{}", json!({"input_error": error})),
        }
    }
}
