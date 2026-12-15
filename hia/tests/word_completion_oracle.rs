//! Test-only transport around the complete unchanged original text crate.
use pipecat_text::{AlignmentLimits, TextSegment, TextSegmentMap, WordCompletion, WordCompletionTracker};
use serde_json::{json, Value};

fn number(v: &Value, key: &str) -> Result<u64, String> {
    v.get(key).and_then(Value::as_u64).ok_or_else(|| format!("{key} must be u64"))
}
fn text<'a>(v: &'a Value, key: &str) -> Result<&'a str, String> {
    v.get(key).and_then(Value::as_str).ok_or_else(|| format!("{key} must be string"))
}
fn optional<'a>(v: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match v.get(key) { None | Some(Value::Null) => Ok(None), Some(Value::String(s)) => Ok(Some(s)),
        _ => Err(format!("{key} must be string or null")) }
}
fn completion(c: &WordCompletion) -> Value {
    json!({"generation":c.generation,"word":c.word,"overflow":c.overflow,
        "source_text":c.source_text,"source_span":c.source_span.map(|s|[s.start,s.end]),
        "display_pos":c.display_pos,"raw_pos":c.raw_pos,"complete":c.complete,
        "suppress_in_context":c.suppress_in_context,"evidence":format!("{:?}",c.evidence)})
}
fn snapshot(t: &WordCompletionTracker) -> Value {
    let m=t.segment_map();
    let last=m.last_completed_segment().map(|s|m.segments().iter().position(|v|std::ptr::eq(s,v)).unwrap());
    let segments:Vec<Value>=m.segments().iter().map(|s|json!({"original":s.original,"tts":s.tts,
        "start":s.original_start,"end":s.original_end,"transformed":s.is_transformed(),
        "tts_alnums":s.tts_alnum_count(),"original_alnums":s.original_alnum_count()})).collect();
    json!({"generation":t.generation(),"complete":t.is_complete(),
        "has_unreported_text":t.has_unreported_text(),"last":t.last_completion().map(completion),
        "accumulated_user":t.accumulated_user_facing_text(),"remaining_user":t.remaining_user_facing_text(),
        "accumulated_tts":t.accumulated_tts_text(),"remaining_tts":t.remaining_tts_text(),
        "accumulated_llm":t.accumulated_llm_text(),"remaining_llm":t.remaining_llm_text(),
        "map":{"tts":m.tts_text(),"original":m.original_text(),"llm":m.llm_text(),
            "raw_pos":m.raw_pos(),"user_pos":m.user_facing_pos(),"llm_pos":m.llm_pos(),
            "reported_pos":m.llm_reported_pos(),"last_completed":last,"overflow":m.last_overflow(),
            "leading_duplicate":m.last_leading_duplicate(),"resynchronized":m.last_resynchronized(),
            "transformed":m.in_transformed_segment(),"complete":m.is_complete(),"segments":segments}})
}
fn observe(v: &Value) -> Result<Value,String> {
    let generation=number(v,"generation")?;
    let tts=text(v,"tts")?;let llm=optional(v,"llm")?;let display=optional(v,"display")?;
    let mut limits=AlignmentLimits::default();
    if let Some(row)=v.get("limits") {
        let a=row.as_array().filter(|a|a.len()==6).ok_or("limits must have six integers")?;
        let values:Vec<usize>=a.iter().map(|x|x.as_u64().map(|n|n as usize).ok_or("invalid limit"))
            .collect::<Result<_,_>>()?;
        limits=AlignmentLimits{max_text_bytes:values[0],max_tokens:values[1],max_segments:values[2],
            max_word_bytes:values[3],max_diff_work:values[4],lookahead_words:values[5]};
    }
    let mut map_events=0usize;
    let constructed=if v.get("constructor").and_then(Value::as_str)==Some("from_map") {
        let display=display.ok_or("from_map requires explicit display")?;
        let map=if let Some(rows)=v.get("segments") {
            let rows=rows.as_array().ok_or("segments must be an array")?;
            let mut segments=Vec::new();
            for row in rows { segments.push(TextSegment{original:text(row,"original")?.to_owned(),
                tts:text(row,"tts")?.to_owned(),original_start:number(row,"start")? as usize,
                original_end:number(row,"end")? as usize}); }
            TextSegmentMap::from_segments(tts,display,llm,segments,limits)
        } else { TextSegmentMap::new(tts,display,llm,limits) };
        match map {
            Err(e)=>return Ok(json!({"ok":false,"error":format!("{e:?}"),"map_events":map_events})),
            Ok(mut map)=>{
                if let Some(events)=v.get("map_events") {
                    for word in events.as_array().ok_or("map_events must be an array")? {
                        let word=word.as_str().ok_or("map event must be string")?;map_events+=1;
                        if let Err(e)=map.advance_word(word) {
                            return Ok(json!({"ok":false,"error":format!("{e:?}"),"map_events":map_events}));
                        }
                    }
                }
                let has_llm=match v.get("has_llm") {None=>llm.is_some(),Some(value)=>value.as_bool().ok_or("has_llm must be bool")?};
                Ok(WordCompletionTracker::from_map(generation,map,has_llm))
            }
        }
    } else { WordCompletionTracker::new(generation,tts,llm,display,limits) };
    let mut tracker=match constructed {Ok(t)=>t,Err(e)=>return Ok(json!({"ok":false,"error":format!("{e:?}"),"map_events":map_events}))};
    let initial=snapshot(&tracker);let mut observations=Vec::new();
    for event in v.get("events").and_then(Value::as_array).ok_or("events must be array")? {
        let result=match text(event,"op")? {
            "add"=>tracker.add_word(number(event,"generation")?,text(event,"word")?)
                .map(|c|json!({"ok":true,"completion":completion(&c)})),
            "complete"=>tracker.complete_unreported(number(event,"generation")?,optional(event,"overflow")?)
                .map(|c|json!({"ok":true,"completion":completion(&c)})),
            "reset"=>tracker.reset(number(event,"generation")?).map(|()|json!({"ok":true})),
            "belongs"=>tracker.word_belongs_here(text(event,"word")?).map(|b|json!({"ok":true,"belongs":b})),
            _=>return Err("unknown original operation".into())
        }.unwrap_or_else(|e|json!({"ok":false,"error":format!("{e:?}")}));
        observations.push(json!({"result":result,"snapshot":snapshot(&tracker)}));
    }
    Ok(json!({"ok":true,"initial":initial,"events":observations,"final":snapshot(&tracker),"map_events":map_events}))
}
#[no_mangle]
pub unsafe extern "C" fn oracle_word_completion(source:*const u8,length:u64,output:*mut u8,capacity:u64)->u64 {
    const LIMIT:u64=64*1024*1024;
    if length>LIMIT||(length!=0&&source.is_null()){return u64::MAX;}
    let input=if length==0{&[][..]}else{std::slice::from_raw_parts(source,length as usize)};
    let result=serde_json::from_slice::<Value>(input).map_err(|e|e.to_string()).and_then(|v|observe(&v))
        .unwrap_or_else(|e|json!({"input_error":e}));
    let bytes=serde_json::to_vec(&result).unwrap();if bytes.len() as u64>LIMIT{return u64::MAX;}
    if !output.is_null(){if capacity<bytes.len() as u64{return u64::MAX-1;}std::ptr::copy_nonoverlapping(bytes.as_ptr(),output,bytes.len());}
    bytes.len() as u64
}
