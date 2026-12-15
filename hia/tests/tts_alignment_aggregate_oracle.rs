//! Test-only observation of the complete unchanged original TTS alignment crates.
//! Every registered input is an explicitly complete aggregate. No sentence or
//! tracker, timing, queue, or frame-mapping algorithm is reproduced here.
use pipecat_core::{Frame, FrameData, TextFrame};
use pipecat_text::{
    AlignmentLimits, ContextId, SegmentId, SequencerEvent, SequencerLimits,
    TokenReporting, TokenSequencerEvent, TokenSequencerLimits, TtsAlignment,
    TtsAlignmentEvent, TtsAlignmentFrames, TtsAlignmentLimits, TtsTextChannels,
    WordCompletion,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::sync::Mutex;

static OBSERVATION_LOCK: Mutex<()> = Mutex::new(());

fn number(value: &Value, key: &str) -> Result<u64, String> {
    value.get(key).and_then(Value::as_u64).ok_or_else(|| format!("{key} must be u64"))
}
fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str, String> {
    value.get(key).and_then(Value::as_str).ok_or_else(|| format!("{key} must be string"))
}
fn boolean(value: &Value, key: &str) -> Result<bool, String> {
    value.get(key).and_then(Value::as_bool).ok_or_else(|| format!("{key} must be bool"))
}
fn optional<'a>(value: &'a Value, key: &str) -> Result<Option<&'a str>, String> {
    match value.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        _ => Err(format!("{key} must be string or null")),
    }
}
fn limits(value: &Value) -> Result<TtsAlignmentLimits, String> {
    let rows = value.get("limits").and_then(Value::as_array)
        .filter(|a| a.len() == 13).ok_or("limits must contain thirteen u64 values")?;
    let a: Vec<usize> = rows.iter().map(|n| n.as_u64().map(|n| n as usize)
        .ok_or("invalid limit")).collect::<Result<_, _>>()?;
    Ok(TtsAlignmentLimits {
        sequencer: TokenSequencerLimits {
            sequencer: SequencerLimits {
                max_contexts: a[0], max_slots: a[1], max_pending_text_bytes: a[2],
                alignment: AlignmentLimits {
                    max_text_bytes: a[3], max_tokens: a[4], max_segments: a[5],
                    max_word_bytes: a[6], max_diff_work: a[7], lookahead_words: a[8],
                },
            },
            max_buffered_words: a[9], max_buffered_word_bytes: a[10],
        },
        max_pending_events: a[11], max_pending_event_bytes: a[12],
    })
}
fn context(id: ContextId) -> Value {
    json!({"generation": id.generation(), "serial": id.serial()})
}
fn segment(id: SegmentId) -> Value {
    json!({"generation": id.generation(), "serial": id.serial()})
}
fn completion(c: &WordCompletion) -> Value {
    json!({"generation":c.generation,"word":c.word,"overflow":c.overflow,
        "source_text":c.source_text,"source_span":c.source_span.map(|s|[s.start,s.end]),
        "display_pos":c.display_pos,"raw_pos":c.raw_pos,"complete":c.complete,
        "suppress_in_context":c.suppress_in_context,"evidence":format!("{:?}",c.evidence)})
}
fn event(value: &TtsAlignmentEvent, expected: ContextId) -> Result<Value, String> {
    let (owner, data) = match &value.event {
        TokenSequencerEvent::Promoted { context: c, segment: s, sentence } => (*c,
            json!({"kind":"promoted","context":context(*c),"segment":segment(*s),
                "synthesis":sentence.tts_text,"display":sentence.user_facing_text,
                "original":sentence.llm_text})),
        TokenSequencerEvent::Progress { context: c, segment: s, pts_ns, text,
            accumulated_text, remaining_text, evidence } => (*c,
            json!({"kind":"progress","context":context(*c),"segment":segment(*s),
                "pts_ns":pts_ns,"text":text,"accumulated":accumulated_text,
                "remaining":remaining_text,"evidence":format!("{evidence:?}")})),
        TokenSequencerEvent::Alignment(alignment) => match alignment {
            SequencerEvent::Word { context: c, segment: s, pts_ns, completion: item,
                append_to_context, includes_inter_frame_spaces } => (*c,
                json!({"kind":"word","context":context(*c),"segment":segment(*s),
                    "pts_ns":pts_ns,"completion":completion(item),"append":append_to_context,
                    "spaces":includes_inter_frame_spaces})),
            SequencerEvent::Unreported { context: c, segment: s, pts_ns, completion: item,
                append_to_context, includes_inter_frame_spaces } => (*c,
                json!({"kind":"unreported","context":context(*c),"segment":segment(*s),
                    "pts_ns":pts_ns,"completion":completion(item),"append":append_to_context,
                    "spaces":includes_inter_frame_spaces})),
            SequencerEvent::Skipped { context: c, segment: s, text, raw_text,
                transport_destination, pts_ns } => (*c,
                json!({"kind":"skipped","context":context(*c),"segment":segment(*s),
                    "text":text,"original":raw_text,"destination":transport_destination,
                    "pts_ns":pts_ns})),
            SequencerEvent::UnmatchedWord { context: c, word, pts_ns } => (*c,
                json!({"kind":"unmatched","context":context(*c),"word":word,"pts_ns":pts_ns})),
        },
    };
    if owner != expected { return Err("original emitted a foreign opaque context".into()); }
    Ok(json!({"event":data,"pts_ns":value.pts_ns,"outcome":format!("{:?}",value.synthesis_outcome),
        "aggregated_by":value.aggregated_by,"audio_offset_ns":value.audio_offset_ns,
        "spaces":value.includes_inter_frame_spaces}))
}

#[derive(Default)]
struct Counts {
    alignment_new: u64,
    mapper_new: u64,
    methods: BTreeMap<String, u64>,
    mapper_convert: u64,
    snapshots: u64,
    events: u64,
}
impl Counts {
    fn method(&mut self, name: &str) { *self.methods.entry(name.into()).or_default() += 1; }
}
fn snapshot(bridge: &TtsAlignment, counts: &mut Counts) -> Value {
    counts.snapshots += 1;
    let boundary = match bridge.boundary_pts() {
        Ok(n) => json!({"ok":true,"value":n}),
        Err(e) => json!({"ok":false,"error":e.to_string()}),
    };
    json!({"context":context(bridge.context()),"baseline":bridge.baseline(),
        "last_pts":bridge.last_pts(),"closed":bridge.is_closed(),"boundary":boundary})
}

// Actual Frame IDs and names come from the original mapper. Only the process
// global starting offsets are normalized. References are resolved against real
// emitted anchor IDs; a missing or duplicate identity aborts the observation.
struct Identities {
    base: u64,
    last: u64,
    emitted: u64,
    anchors: BTreeMap<u64, u64>,
    names: BTreeMap<String, (u64, u64)>,
}
impl Identities {
    fn reference(&self, raw: u64) -> Result<u64, String> {
        self.anchors.get(&raw).copied().ok_or_else(|| "original frame references an unemitted anchor".into())
    }
    fn frames(&mut self, frames: Vec<Frame>) -> Result<Vec<Value>, String> {
        let mut rows = Vec::new();
        for frame in frames {
            if frame.id <= self.last { return Err("original Frame IDs are not strictly increasing".into()); }
            let id = frame.id.checked_sub(self.base).ok_or("original Frame ID wrapped")?;
            self.last = frame.id;
            self.emitted += 1;
            let (class, ordinal) = frame.name.rsplit_once('#').ok_or("original Frame name has no ordinal")?;
            let ordinal: u64 = ordinal.parse().map_err(|_| "original Frame name ordinal is invalid")?;
            let relative_name = match self.names.get_mut(class) {
                None => { self.names.insert(class.into(), (ordinal, ordinal)); 0 },
                Some((first, last)) => {
                    if ordinal <= *last { return Err("original class names are not increasing".into()); }
                    *last = ordinal;
                    ordinal - *first
                },
            };
            let (kind, payload) = match &frame.data {
                FrameData::AggregatedText(a) => {
                    if a.will_be_spoken && self.anchors.insert(frame.id, id).is_some() {
                        return Err("duplicate original anchor ID".into());
                    }
                    ("aggregate", serde_json::to_value(a).map_err(|e| e.to_string())?)
                },
                FrameData::TtsText(a) => ("word", serde_json::to_value(a).map_err(|e| e.to_string())?),
                FrameData::AggregatedTextProgress(a) => {
                    let mut payload = serde_json::to_value(a).map_err(|e| e.to_string())?;
                    payload["segment_id"] = json!(self.reference(a.segment_id)?);
                    ("progress", payload)
                },
                FrameData::TtsAlignmentDiagnostic(a) => {
                    let mut payload = serde_json::to_value(a).map_err(|e| e.to_string())?;
                    payload["segment_id"] = match a.segment_id {
                        None => Value::Null, Some(raw) => json!(self.reference(raw)?),
                    };
                    ("diagnostic", payload)
                },
                _ => return Err("original mapper emitted an unexpected Frame variant".into()),
            };
            let mut metadata = serde_json::to_value(&frame.metadata).map_err(|e| e.to_string())?;
            let map = metadata.as_object_mut().ok_or("metadata is not an object")?;
            if let Some(raw) = map.get("segment_id") {
                let raw = raw.as_u64().ok_or("original anchor metadata is not u64")?;
                map.insert("segment_id".into(), json!(self.reference(raw)?));
            }
            let audio_offset_bits = match map.remove("audio_offset_seconds") {
                None => None,
                Some(value) => Some(value.as_f64().ok_or("audio offset is not f64")?.to_bits()),
            };
            // The payload itself is serialized by the original payload's serde
            // implementation. The only edits above are explicit ID rebasing.
            rows.push(json!({"id":id,"name_class":class,"name_index":relative_name,
                "kind":kind,"payload":payload,"pts":frame.pts,"pipeline_pts":frame.has_pipeline_pts(),
                "metadata":metadata,"audio_offset_bits":audio_offset_bits,
                "transport_source":frame.transport_source,"transport_destination":frame.transport_destination,
                "broadcast_sibling_id":frame.broadcast_sibling_id,"interruptible":frame.interruptible}));
            // Retain immutable anchor identities for validating later observations;
            // the actual mapper, not this table, owns its live-anchor budget.
        }
        Ok(rows)
    }
}

fn run(value: &Value, identities: &mut Identities, counts: &mut Counts) -> Result<Value, String> {
    let generation = number(value, "generation")?;
    let append = boolean(value, "append")?;
    let reporting = match text(value, "reporting")? {
        "words" => TokenReporting::WordTimestamps,
        "completion" => TokenReporting::SynthesisCompletion,
        _ => return Err("unknown reporting mode".into()),
    };
    let config = limits(value)?;
    let language = optional(value, "language")?;
    let context_name = text(value, "context_id")?;
    let max_anchors = number(value, "max_anchors")? as usize;
    let operations = value.get("events").and_then(Value::as_array).ok_or("events must be an array")?;
    counts.alignment_new += 1;
    let mut bridge = match TtsAlignment::new(generation, append, reporting, language, config) {
        Ok(v) => v,
        Err(e) => return Ok(json!({"ok":false,"phase":"alignment_new","error":e.to_string()})),
    };
    counts.mapper_new += 1;
    let mut mapper = match TtsAlignmentFrames::new(context_name.into(), bridge.context(), append, max_anchors) {
        Ok(v) => v,
        Err(e) => return Ok(json!({"ok":false,"phase":"mapper_new","error":e.to_string()})),
    };
    let initial = snapshot(&bridge, counts);
    let mut steps = Vec::new();
    for operation in operations {
        let op = text(operation, "op")?;
        let mut observation;
        if op == "snapshot" {
            observation = json!({"ok":true,"events":[],"frames":[]});
        } else if op == "boundary" {
            counts.method(op);
            observation = match bridge.boundary_pts() {
                Ok(value) => json!({"ok":true,"value":value,"events":[],"frames":[]}),
                Err(e) => json!({"ok":false,"phase":"alignment","error":e.to_string()}),
            };
        } else if op == "cancel" {
            counts.method(op);
            bridge.cancel();
            observation = json!({"ok":true,"events":[],"frames":[]});
        } else {
            counts.method(op);
            let result = match op {
                "register" => bridge.register_prepared(&TtsTextChannels {
                    synthesis: text(operation, "synthesis")?.into(),
                    display: text(operation, "display")?.into(),
                    original: text(operation, "original")?.into(),
                }, true, text(operation, "aggregated_by")?, boolean(operation, "spaces")?),
                "skip" => bridge.skipped_prepared(text(operation, "display")?,
                    text(operation, "original")?, optional(operation, "destination")?,
                    text(operation, "aggregated_by")?, boolean(operation, "spaces")?),
                "word" => bridge.word(text(operation, "text")?,
                    f64::from_bits(number(operation, "seconds_bits")?), boolean(operation, "spaces")?),
                "start" => bridge.start_audio(number(operation, "now")?, number(operation, "previous")?),
                "finish" => bridge.finish_success(number(operation, "now")?, number(operation, "previous")?),
                "finalize" => bridge.finalize(),
                _ => return Err(format!("unknown complete-aggregate operation {op}")),
            };
            observation = match result {
                Err(e) => json!({"ok":false,"phase":"alignment","error":e.to_string()}),
                Ok(events) => {
                    let witnessed = events.iter().map(|e| event(e, bridge.context())).collect::<Result<Vec<_>, _>>()?;
                    counts.events += witnessed.len() as u64;
                    counts.mapper_convert += 1;
                    match mapper.convert(events) {
                        Ok(frames) => json!({"ok":true,"events":witnessed,"frames":identities.frames(frames)?}),
                        Err(e) => {
                            // This is the explicit service-adapter terminal rule.
                            // Frame conversion is original; no partial batch is
                            // returned, and the original bridge is cancelled.
                            counts.method("cancel_after_mapper_error");
                            bridge.cancel();
                            json!({"ok":false,"phase":"frames","error":e.to_string(),"events":witnessed})
                        },
                    }
                },
            };
        }
        observation["op"] = json!(op);
        observation["state"] = snapshot(&bridge, counts);
        steps.push(observation);
    }
    Ok(json!({"ok":true,"initial":initial,"steps":steps}))
}

fn observe(value: &Value) -> Result<Value, String> {
    // Two real Frame allocations bracket a trace. Their IDs expose *all* mapper
    // allocations, including a discarded partial batch, without reading private
    // globals or substituting a reference frame allocator.
    let before = Frame::new(FrameData::Text(TextFrame::new(""))).id;
    let mut identities = Identities { base:before, last:before, emitted:0,
        anchors:BTreeMap::new(), names:BTreeMap::new() };
    let mut counts = Counts::default();
    let mut result = run(value, &mut identities, &mut counts)?;
    let after = Frame::new(FrameData::Text(TextFrame::new(""))).id;
    let allocated = after.checked_sub(before).and_then(|n| n.checked_sub(1))
        .ok_or("original Frame allocation counter wrapped")?;
    if after <= identities.last || allocated < identities.emitted {
        return Err("inconsistent original Frame allocation identities".into());
    }
    result["execution"] = json!({"alignment_new":counts.alignment_new,"mapper_new":counts.mapper_new,
        "methods":counts.methods,"mapper_convert":counts.mapper_convert,"snapshots":counts.snapshots,
        "events":counts.events,"emitted_frames":identities.emitted,"allocated_frames":allocated,
        "frame_probes":2});
    Ok(result)
}

#[no_mangle]
pub unsafe extern "C" fn oracle_tts_alignment_aggregate(source:*const u8,length:u64,output:*mut u8,capacity:u64)->u64 {
    const LIMIT:u64=64*1024*1024;
    if length>LIMIT || (length!=0 && source.is_null()) { return u64::MAX; }
    let _guard = OBSERVATION_LOCK.lock().unwrap();
    let input = if length==0 { &[][..] } else { std::slice::from_raw_parts(source,length as usize) };
    let result = serde_json::from_slice::<Value>(input).map_err(|e|e.to_string())
        .and_then(|v|observe(&v)).unwrap_or_else(|error|json!({"input_error":error}));
    let bytes = serde_json::to_vec(&result).unwrap();
    if bytes.len() as u64 > LIMIT { return u64::MAX; }
    if !output.is_null() {
        if capacity < bytes.len() as u64 { return u64::MAX-1; }
        std::ptr::copy_nonoverlapping(bytes.as_ptr(),output,bytes.len());
    }
    bytes.len() as u64
}
