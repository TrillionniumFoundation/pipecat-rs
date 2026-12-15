//! Test-only calls into the complete unchanged pipecat-text and locked SentenceX crates.
//! No sentence, quote, abbreviation, list, or language-normalization rule is reproduced here.
use pipecat_text::string::{match_endofsentence, resolve_sentence_tokenizer_language};
use regex::Regex;
use serde_json::{json, Value};
use std::sync::LazyLock;

static WORD: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\A\w\z").unwrap());
static DIGIT: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\A\d\z").unwrap());
static CASED: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\A\p{Cased}\z").unwrap());
static IGNORABLE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\A\p{Case_Ignorable}\z").unwrap());

fn language(value: &Value) -> Result<Option<&str>, String> {
    match value.get("language") {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        _ => Err("language must be a string or null".into()),
    }
}

fn observe(value: &Value) -> Result<Value, String> {
    match value.get("op").and_then(Value::as_str).unwrap_or("boundary") {
        "tables" => {
            let codes = value.get("languages").and_then(Value::as_array).ok_or("languages must be an array")?;
            let mut rows = Vec::new();
            for code in codes {
                let code = code.as_str().ok_or("language code must be a string")?;
                let original = sentencex::language_factory(code);
                let mut abbreviations: Vec<String> = original.get_abbreviations().iter().cloned().collect();
                let mut starters: Vec<String> = original.get_sentence_starters().iter().cloned().collect();
                let mut fronting: Vec<String> = original.get_fronting_words().iter().cloned().collect();
                abbreviations.sort(); starters.sort(); fronting.sort();
                rows.push(json!({"code":code,"abbreviations":abbreviations,"starters":starters,
                    "fronting":fronting,"abbreviation_char":original.get_abbreviation_char(),
                    "sentence_regex":original.get_sentence_break_regex().as_str(),
                    "fallbacks":sentencex::languages::get_fallbacks(code)}));
            }
            Ok(json!({"ok":true,"tables":rows,"rust_unicode_version":char::UNICODE_VERSION}))
        }
        "lower" => {
            let text = value.get("text").and_then(Value::as_str).ok_or("text must be a string")?;
            Ok(json!({"ok":true,"lower":text.to_lowercase()}))
        }
        "inspect" => {
            let text = value.get("text").and_then(Value::as_str).ok_or("text must be a string")?;
            let resolved = resolve_sentence_tokenizer_language(language(value)?);
            let original = sentencex::language_factory(&resolved);
            let mut ranges = Vec::new(); original.get_skippable_ranges(text, &mut ranges);
            let ranges: Vec<Value> = ranges.into_iter().map(|r|json!({
                "start":r.start,"end":r.end,"kind":format!("{:?}",r.range_type),
                "mispairing":format!("{:?}",r.quote_mispairing),
                "quote":r.quote_pair.map(|p|json!({"open":p.open,"close":p.close,"ambiguous":p.ambiguous}))
            })).collect();
            let matches: Vec<Value> = original.get_sentence_break_regex().find_iter(text).map(|m|json!({
                "start":m.start(),"end":m.end(),"boundary":original.find_boundary(text,m.start(),m.end()),
                "strong":original.has_strong_sentence_break(text,m.start(),m.end())
            })).collect();
            Ok(json!({"ok":true,"resolved_language":resolved,"ranges":ranges,"matches":matches}))
        }
        "boundary" => {
            let text = value.get("text").and_then(Value::as_str).ok_or("text must be a string")?;
            let requested = language(value)?;
            let resolved = resolve_sentence_tokenizer_language(requested);
            let boundary = match_endofsentence(text, requested);
            let end_byte = text.char_indices().nth(boundary).map_or(text.len(), |(i,_)|i);
            let trimmed = text.trim_end();
            let spans: Vec<Value> = sentencex::segment(&resolved, trimmed).into_iter().map(|span| {
                let start = span.as_ptr() as usize - trimmed.as_ptr() as usize;
                assert!(start <= trimmed.len() && span.len() <= trimmed.len() - start);
                assert_eq!(&trimmed[start..start+span.len()],span);
                json!({"start_byte":start,"end_byte":start+span.len(),"text":span})
            }).collect();
            Ok(json!({"ok":true,"resolved_language":resolved,"end_chars":boundary,
                "end_byte":end_byte,"input_chars":text.chars().count(),
                "trimmed_bytes":trimmed.len(),"segments":spans}))
        }
        _ => Err("unknown original operation".into()),
    }
}

#[no_mangle]
pub unsafe extern "C" fn oracle_sentence_boundary(source:*const u8,length:u64,output:*mut u8,capacity:u64)->u64 {
    const LIMIT:u64=64*1024*1024;
    if length>LIMIT || (length!=0 && source.is_null()) {return u64::MAX;}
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

/// Exhaustive scalar data, not a sentence-result lookup. Each 40-byte LE record is
/// cp, flags, lower[3], upper[3], lower_count, upper_count. Unused mappings are MAX.
/// Flags 0..9: alphabetic,numeric,lowercase,uppercase,whitespace,regex-word,
/// regex-digit,regex-Cased,regex-Case_Ignorable,original single-scalar has_alnum.
/// Flags 16..19 record *actual*
/// contextual sigma results in four strings for independent Unicode-table checks.
#[no_mangle]
pub unsafe extern "C" fn oracle_sentence_unicode(start:u32,count:u32,output:*mut u8,capacity:u64)->u64 {
    let stop=match start.checked_add(count){Some(v) if v<=0x110000=>v,_=>return u64::MAX};
    let valid=(start..stop).filter(|&cp|char::from_u32(cp).is_some()).count();
    let needed=valid as u64*40;
    if output.is_null(){return needed;}
    if capacity<needed{return u64::MAX-1;}
    let mut cursor=0usize;
    for cp in start..stop {
        let Some(c)=char::from_u32(cp) else{continue};
        let mut text=[0u8;4];let s=c.encode_utf8(&mut text);
        let mut flags=u32::from(c.is_alphabetic()) | u32::from(c.is_numeric())<<1
            | u32::from(c.is_lowercase())<<2 | u32::from(c.is_uppercase())<<3
            | u32::from(c.is_whitespace())<<4 | u32::from(WORD.is_match(s))<<5
            | u32::from(DIGIT.is_match(s))<<6 | u32::from(CASED.is_match(s))<<7
            | u32::from(IGNORABLE.is_match(s))<<8
            | u32::from(pipecat_text::alnum_utils::has_alnum(s))<<9;
        let after=format!("AΣ{c}").to_lowercase().chars().nth(1)==Some('σ');
        let after_a=format!("AΣ{c}A").to_lowercase().chars().nth(1)==Some('σ');
        let before=format!("{c}Σ").to_lowercase().chars().next_back()==Some('ς');
        let before_a=format!("A{c}Σ").to_lowercase().chars().next_back()==Some('ς');
        flags|=u32::from(after)<<16 | u32::from(after_a)<<17
            | u32::from(before)<<18 | u32::from(before_a)<<19;
        let mut row=[u32::MAX;10];row[0]=cp;row[1]=flags;
        let lower:Vec<char>=c.to_lowercase().collect();let upper:Vec<char>=c.to_uppercase().collect();
        assert!(!lower.is_empty()&&lower.len()<=3&&!upper.is_empty()&&upper.len()<=3);
        for (i,c) in lower.iter().enumerate(){row[2+i]=*c as u32;}
        for (i,c) in upper.iter().enumerate(){row[5+i]=*c as u32;}
        row[8]=lower.len() as u32;row[9]=upper.len() as u32;
        for v in row {let raw=v.to_le_bytes();std::ptr::copy_nonoverlapping(raw.as_ptr(),output.add(cursor),4);cursor+=4;}
    }
    needed
}
