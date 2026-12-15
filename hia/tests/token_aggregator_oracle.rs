//! Test-only transport to unchanged public SimpleTextAggregator/SkipTagsAggregator.
use pipecat_text::{AggregationType, SimpleTextAggregator, SkipTagsAggregator, TextAggregator};
use serde_json::{json, Value};

fn language(value: &Value) -> Result<Option<&str>, ()> {
    if value.is_null() { Ok(None) } else { value.as_str().map(Some).ok_or(()) }
}

fn observation(aggregator: &dyn TextAggregator, counts: &mut [u64; 8]) -> Value {
    counts[1] += 1;
    counts[6] += 1;
    counts[7] += 1;
    json!({"text":aggregator.text(), "language":aggregator.language(),
           "aggregation_type":aggregator.aggregation_type().to_string()})
}

fn observe(raw: &[u8]) -> Result<Value, ()> {
    let value: Value = serde_json::from_slice(raw).map_err(|_| ())?;
    let mode = match value.get("mode").and_then(Value::as_str).ok_or(())? {
        "token" => AggregationType::Token,
        _ => return Err(()),
    };
    let absent = Value::Null;
    let selected = language(value.get("language").unwrap_or(&absent))?;
    let mut aggregator: Box<dyn TextAggregator> = match value.get("kind").and_then(Value::as_str).ok_or(())? {
        "simple" => Box::new(SimpleTextAggregator::new(mode, selected)),
        "skip" => {
            let mut tags = Vec::new();
            for pair in value.get("tags").and_then(Value::as_array).ok_or(())? {
                let pair = pair.as_array().ok_or(())?;
                if pair.len() != 2 { return Err(()); }
                tags.push((pair[0].as_str().ok_or(())?.to_owned(),
                           pair[1].as_str().ok_or(())?.to_owned()));
            }
            Box::new(SkipTagsAggregator::new(tags, mode, selected))
        }
        _ => return Err(()),
    };
    let mut counts = [0u64; 8];
    let initial = observation(aggregator.as_ref(), &mut counts);
    let ops = value.get("ops").and_then(Value::as_array).ok_or(())?;
    let mut steps = Vec::with_capacity(ops.len());
    for op in ops {
        let fields = op.as_array().ok_or(())?;
        let name = fields.first().and_then(Value::as_str).ok_or(())?;
        let result = match name {
            "aggregate" => {
                if fields.len() != 2 { return Err(()); }
                counts[0] += 1;
                serde_json::to_value(aggregator.aggregate(fields[1].as_str().ok_or(())?)).map_err(|_| ())?
            }
            "text" => {
                if fields.len() != 1 { return Err(()); }
                counts[1] += 1;
                serde_json::to_value(aggregator.text()).map_err(|_| ())?
            }
            "flush" => {
                if fields.len() != 1 { return Err(()); }
                counts[2] += 1;
                serde_json::to_value(aggregator.flush()).map_err(|_| ())?
            }
            "reset" => {
                if fields.len() != 1 { return Err(()); }
                counts[3] += 1;
                aggregator.reset();
                Value::Null
            }
            "interrupt" => {
                if fields.len() != 1 { return Err(()); }
                counts[4] += 1;
                aggregator.handle_interruption();
                Value::Null
            }
            "set_language" => {
                if fields.len() != 2 { return Err(()); }
                counts[5] += 1;
                aggregator.set_language(language(&fields[1])?);
                Value::Null
            }
            "language" => {
                if fields.len() != 1 { return Err(()); }
                counts[6] += 1;
                Value::String(aggregator.language().to_owned())
            }
            "aggregation_type" => {
                if fields.len() != 1 { return Err(()); }
                counts[7] += 1;
                Value::String(aggregator.aggregation_type().to_string())
            }
            _ => return Err(()),
        };
        let state = observation(aggregator.as_ref(), &mut counts);
        steps.push(json!({"result":result, "state":state}));
    }
    Ok(json!({"ok":true, "initial":initial, "steps":steps, "execution":{
        "constructor_calls":1, "aggregate_calls":counts[0], "text_calls":counts[1],
        "flush_calls":counts[2], "reset_calls":counts[3], "interrupt_calls":counts[4],
        "set_language_calls":counts[5], "language_calls":counts[6],
        "aggregation_type_calls":counts[7]}}))
}

#[no_mangle]
pub unsafe extern "C" fn oracle_token_aggregator(
    input: *const u8, length: u64, output: *mut u8, capacity: u64,
) -> u64 {
    if length > 16 * 1024 * 1024 || (input.is_null() && length != 0) { return u64::MAX; }
    let raw = if length == 0 { &[] } else { std::slice::from_raw_parts(input, length as usize) };
    let value = match observe(raw) { Ok(value) => value, Err(()) => return u64::MAX };
    let bytes = serde_json::to_vec(&value).expect("public aggregation result serializes");
    let needed = bytes.len() as u64;
    if !output.is_null() && capacity >= needed {
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), output, bytes.len());
    }
    needed
}
