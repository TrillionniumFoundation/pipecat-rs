//! Test-only calls to the complete unchanged original frame-mapper crates.
//! Opaque identities come from original public constructors; no mapper rule
//! or identity allocator is reimplemented in this bridge.
use pipecat_core::{AggregatedTextFrame, AggregatedTextProgressFrame, Frame, FrameData,
    TextFrame, TtsAlignmentDiagnosticFrame, TtsAlignmentEvidence, TtsSynthesisOutcome};
use pipecat_text::{AggregatedFrameSequencer, AlignmentEvidence, CharacterSpan, ContextId,
    ParallelSentence, SegmentId, SequencerEvent, SequencerLimits, SynthesisOutcome,
    TokenSequencerEvent, TtsAlignmentEvent, TtsAlignmentFrames, WordCompletion};
use serde_json::{json,Value};
use std::collections::BTreeMap;
use std::sync::Mutex;
static OBSERVATION_LOCK:Mutex<()>=Mutex::new(());
const CLASSES:[&str;4]=["AggregatedTextFrame","TTSTextFrame","AggregatedTextProgressFrame","NativeTtsAlignmentDiagnosticFrame"];
fn n(v:&Value,k:&str)->Result<u64,String>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("{k} must be u64"))}
fn s<'a>(v:&'a Value,k:&str)->Result<&'a str,String>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("{k} must be string"))}
fn b(v:&Value,k:&str)->Result<bool,String>{v.get(k).and_then(Value::as_bool).ok_or_else(||format!("{k} must be bool"))}
fn opt(v:&Value,k:&str)->Result<Option<String>,String>{match v.get(k){None|Some(Value::Null)=>Ok(None),Some(Value::String(x))=>Ok(Some(x.clone())),_=>Err(format!("{k} must be optional string"))}}
fn optional_number(v:&Value,k:&str)->Result<Option<u64>,String>{match v.get(k){None|Some(Value::Null)=>Ok(None),Some(x)=>x.as_u64().map(Some).ok_or_else(||format!("{k} must be optional u64"))}}
fn evidence(v:&Value)->Result<AlignmentEvidence,String>{Ok(match s(v,"evidence")?{
    "ProviderReport"=>AlignmentEvidence::ProviderReport,"Resynchronized"=>AlignmentEvidence::Resynchronized,
    "UnreportedRemainder"=>AlignmentEvidence::UnreportedRemainder,"AlreadyComplete"=>AlignmentEvidence::AlreadyComplete,
    _=>return Err("unknown alignment evidence".into())})}
fn completion(v:&Value)->Result<WordCompletion,String>{
    let span=match v.get("source_span"){
        None|Some(Value::Null)=>None,
        Some(Value::Array(x)) if x.len()==2=>Some(CharacterSpan{
            start:x[0].as_u64().ok_or("invalid source start")? as usize,
            end:x[1].as_u64().ok_or("invalid source end")? as usize}),
        _=>return Err("source span must be optional pair".into())};
    Ok(WordCompletion{generation:n(v,"generation")?,word:opt(v,"word")?,overflow:opt(v,"overflow")?,
        source_text:opt(v,"source")?,source_span:span,display_pos:n(v,"display_pos")? as usize,
        raw_pos:n(v,"raw_pos")? as usize,complete:b(v,"complete")?,suppress_in_context:b(v,"suppress")?,evidence:evidence(v)?})
}
fn event(v:&Value,contexts:&[ContextId],segments:&[SegmentId])->Result<TtsAlignmentEvent,String>{
    let context=*contexts.get(n(v,"context")? as usize).ok_or("unknown context selector")?;
    let kind=s(v,"kind")?;
    let segment=*segments.get(n(v,"segment")? as usize).ok_or("unknown segment selector")?;
    let inner=match kind{
        "promoted"=>TokenSequencerEvent::Promoted{context,segment,sentence:ParallelSentence{
            tts_text:s(v,"tts")?.into(),llm_text:s(v,"original")?.into(),user_facing_text:s(v,"display")?.into()}},
        "progress"=>TokenSequencerEvent::Progress{context,segment,pts_ns:n(v,"inner_pts")?,text:s(v,"display")?.into(),
            accumulated_text:s(v,"accumulated")?.into(),remaining_text:s(v,"remaining")?.into(),evidence:evidence(v)?},
        "word"=>TokenSequencerEvent::Alignment(SequencerEvent::Word{context,segment,pts_ns:n(v,"inner_pts")?,
            completion:completion(v)?,append_to_context:b(v,"append")?,includes_inter_frame_spaces:b(v,"spaces")?}),
        "unreported"=>TokenSequencerEvent::Alignment(SequencerEvent::Unreported{context,segment,pts_ns:n(v,"inner_pts")?,
            completion:completion(v)?,append_to_context:b(v,"append")?,includes_inter_frame_spaces:b(v,"spaces")?}),
        "skipped"=>TokenSequencerEvent::Alignment(SequencerEvent::Skipped{context,segment,text:s(v,"display")?.into(),
            raw_text:s(v,"original")?.into(),transport_destination:opt(v,"destination")?,pts_ns:optional_number(v,"inner_pts")?}),
        "unmatched"=>TokenSequencerEvent::Alignment(SequencerEvent::UnmatchedWord{context,word:s(v,"word")?.into(),pts_ns:n(v,"inner_pts")?}),
        _=>return Err("unknown event kind".into())};
    let outcome=match s(v,"outcome")?{"Pending"=>SynthesisOutcome::Pending,"Succeeded"=>SynthesisOutcome::Succeeded,_=>return Err("unknown outcome".into())};
    Ok(TtsAlignmentEvent{event:inner,pts_ns:n(v,"pts")?,synthesis_outcome:outcome,aggregated_by:s(v,"aggregated_by")?.into(),
        audio_offset_ns:optional_number(v,"audio_offset")?,includes_inter_frame_spaces:b(v,"timed_spaces")?})
}
fn aggregate()->AggregatedTextFrame{AggregatedTextFrame{text:TextFrame::new(""),aggregated_by:String::new(),
    context_id:None,raw_text:None,will_be_spoken:false}}
fn probes()->Vec<Frame>{vec![
    Frame::new(FrameData::AggregatedText(aggregate())),Frame::new(FrameData::TtsText(aggregate())),
    Frame::new(FrameData::AggregatedTextProgress(AggregatedTextProgressFrame{segment_id:0,context_id:None,
        text:String::new(),aggregated_by:String::new(),accumulated_text:String::new(),remaining_text:String::new()})),
    Frame::new(FrameData::TtsAlignmentDiagnostic(TtsAlignmentDiagnosticFrame{context_id:String::new(),segment_id:None,
        evidence:TtsAlignmentEvidence::Unmatched,synthesis_text:String::new(),original_text:None,
        source_span:None,display_position:None,synthesis_outcome:TtsSynthesisOutcome::Pending}))]}
fn name(frame:&Frame)->Result<(&str,u64),String>{let (class,index)=frame.name.rsplit_once('#').ok_or("bad original frame name")?;
    Ok((class,index.parse().map_err(|_|"bad original frame ordinal")?))}
fn reference(value:u64,base:u64)->Result<u64,String>{value.checked_sub(base).filter(|x|*x!=0).ok_or_else(||"original anchor precedes frame probe".into())}
fn frame(value:Frame,base:u64,names:&BTreeMap<String,u64>)->Result<Value,String>{
    let (class,index)=name(&value)?;let class=class.to_string();
    let ordinal=index.checked_sub(*names.get(&class).ok_or("unexpected original class")?+1).ok_or("name counter wrapped")?;
    let (kind,payload)=match &value.data{
        FrameData::AggregatedText(x)=>("aggregate",serde_json::to_value(x).map_err(|e|e.to_string())?),
        FrameData::TtsText(x)=>("word",serde_json::to_value(x).map_err(|e|e.to_string())?),
        FrameData::AggregatedTextProgress(x)=>{let mut p=serde_json::to_value(x).map_err(|e|e.to_string())?;
            p["segment_id"]=json!(reference(x.segment_id,base)?);("progress",p)},
        FrameData::TtsAlignmentDiagnostic(x)=>{let mut p=serde_json::to_value(x).map_err(|e|e.to_string())?;
            p["segment_id"]=match x.segment_id{None=>Value::Null,Some(id)=>json!(reference(id,base)?)};("diagnostic",p)},
        _=>return Err("unexpected original frame variant".into())};
    let mut metadata=serde_json::to_value(&value.metadata).map_err(|e|e.to_string())?;
    let object=metadata.as_object_mut().ok_or("metadata not an object")?;
    if let Some(id)=object.get("segment_id"){
        let id=reference(id.as_u64().ok_or("anchor not u64")?,base)?;
        object.insert("segment_id".into(),json!(id));
    }
    let offset=match object.remove("audio_offset_seconds"){None=>None,Some(x)=>Some(x.as_f64().ok_or("audio offset not f64")?.to_bits())};
    Ok(json!({"id":reference(value.id,base)?,"name_class":class,"name_index":ordinal,"kind":kind,"payload":payload,
        "pts":value.pts,"pipeline_pts":value.has_pipeline_pts(),"metadata":metadata,"audio_offset_bits":offset,
        "transport_source":value.transport_source,"transport_destination":value.transport_destination,
        "broadcast_sibling_id":value.broadcast_sibling_id,"interruptible":value.interruptible}))
}

#[derive(Default)]
struct Counts{mapper_new:u64,convert_batches:u64,supplied_events:u64,emitted_frames:u64,segments_register:u64}
fn run(v:&Value,base:u64,names:&BTreeMap<String,u64>,counts:&mut Counts)->Result<Value,String>{
    let limits=SequencerLimits{max_slots:1024,..Default::default()};
    let mut owner_a=AggregatedFrameSequencer::new(7,limits).map_err(|e|e.to_string())?;
    let mut owner_b=AggregatedFrameSequencer::new(7,limits).map_err(|e|e.to_string())?;
    let mut owner_c=AggregatedFrameSequencer::new(8,limits).map_err(|e|e.to_string())?;
    let contexts=[owner_a.open_context(true).map_err(|e|e.to_string())?,owner_a.open_context(true).map_err(|e|e.to_string())?,
        owner_b.open_context(true).map_err(|e|e.to_string())?,owner_c.open_context(true).map_err(|e|e.to_string())?];
    let mut segments=Vec::new();
    for (i,context) in contexts.iter().copied().enumerate(){
        for _ in 0..2{
            let owner=match i{0|1=>&mut owner_a,2=>&mut owner_b,_=>&mut owner_c};
            segments.push(owner.register_spoken(context,"x","x","x",false).map_err(|e|e.to_string())?);
            counts.segments_register+=1;
        }
    }
    let extra=n(v,"extra_segments")?;
    if extra>512{return Err("too many test identity probes".into());}
    for _ in 0..extra{
        segments.push(owner_a.register_spoken(contexts[0],"x","x","x",false).map_err(|e|e.to_string())?);
        counts.segments_register+=1;
    }
    let identity=json!({"contexts":contexts.iter().map(|id|json!({"generation":id.generation(),"serial":id.serial()})).collect::<Vec<_>>(),
        "context_equal":contexts.iter().map(|x|contexts.iter().map(|y|x==y).collect::<Vec<_>>()).collect::<Vec<_>>(),
        "segments":segments.iter().map(|id|json!({"generation":id.generation(),"serial":id.serial()})).collect::<Vec<_>>()});
    let specs=v.get("mappers").and_then(Value::as_array).ok_or("mappers must be array")?;
    let mut mappers=Vec::new();
    for (i,spec) in specs.iter().enumerate(){
        let context=*contexts.get(n(spec,"context")? as usize).ok_or("unknown mapper context")?;
        counts.mapper_new+=1;
        match TtsAlignmentFrames::new(s(spec,"context_id")?.into(),context,b(spec,"append")?,n(spec,"max_anchors")? as usize){
            Ok(mapper)=>mappers.push(mapper),
            Err(error)=>return Ok(json!({"ok":false,"phase":"new","mapper":i,"error":error.to_string(),"identities":identity})),
        }
    }
    let batches=v.get("batches").and_then(Value::as_array).ok_or("batches must be array")?;
    let mut out=Vec::new();
    for batch in batches{
        let at=n(batch,"mapper")?;
        let mapper=mappers.get_mut(at as usize).ok_or("unknown mapper selector")?;
        let events=batch.get("events").and_then(Value::as_array).ok_or("events must be array")?.iter()
            .map(|row|event(row,&contexts,&segments)).collect::<Result<Vec<_>,_>>()?;
        counts.convert_batches+=1;counts.supplied_events+=events.len() as u64;
        match mapper.convert(events){
            Ok(frames)=>{counts.emitted_frames+=frames.len() as u64;
                let observed=frames.into_iter().map(|f|frame(f,base,names)).collect::<Result<Vec<_>,_>>()?;
                out.push(json!({"ok":true,"mapper":at,"frames":observed}));},
            Err(error)=>out.push(json!({"ok":false,"mapper":at,"error":error.to_string()})),
        }
    }
    Ok(json!({"ok":true,"batches":out,"identities":identity}))
}
fn observe(value:&Value)->Result<Value,String>{
    // Four actual class-specific Frame allocations bracket each observation.
    // Both discarded Frame IDs and discarded class-name ordinals are exposed.
    let before=probes();let base=before.last().ok_or("missing probes")?.id;
    let mut names=BTreeMap::new();
    for (expected,f) in CLASSES.iter().zip(&before){let (class,index)=name(f)?;
        if class!=*expected{return Err("original probe class changed".into());}
        names.insert(class.to_string(),index);
    }
    let mut counts=Counts::default();let mut result=run(value,base,&names,&mut counts)?;
    let after=probes();
    let allocated=after[0].id.checked_sub(base).and_then(|n|n.checked_sub(1)).ok_or("frame identity wrapped")?;
    let mut allocations=BTreeMap::new();
    for f in &after{let (class,index)=name(f)?;
        let used=index.checked_sub(*names.get(class).ok_or("probe class changed")?).and_then(|n|n.checked_sub(1)).ok_or("class ordinal wrapped")?;
        allocations.insert(class.to_string(),used);
    }
    if allocated<counts.emitted_frames || allocations.values().sum::<u64>()!=allocated{return Err("inconsistent original frame allocations".into());}
    result["execution"]=json!({"sequencers_new":3,"contexts_open":4,"segments_register":counts.segments_register,
        "mapper_new":counts.mapper_new,"convert_batches":counts.convert_batches,"supplied_events":counts.supplied_events,
        "emitted_frames":counts.emitted_frames,"allocated_frames":allocated,"name_allocations":allocations,"frame_probes":8});
    Ok(result)
}
#[no_mangle]
pub unsafe extern "C" fn oracle_tts_alignment_frames(source:*const u8,length:u64,output:*mut u8,capacity:u64)->u64{
    const LIMIT:u64=64*1024*1024;
    if length>LIMIT || (length!=0 && source.is_null()){return u64::MAX;}
    let _guard=OBSERVATION_LOCK.lock().unwrap();
    let input=if length==0{&[][..]}else{std::slice::from_raw_parts(source,length as usize)};
    let result=serde_json::from_slice::<Value>(input).map_err(|e|e.to_string()).and_then(|v|observe(&v))
        .unwrap_or_else(|error|json!({"input_error":error}));
    let bytes=serde_json::to_vec(&result).unwrap();
    if bytes.len() as u64>LIMIT{return u64::MAX;}
    if !output.is_null(){if capacity<bytes.len() as u64{return u64::MAX-1;}
        std::ptr::copy_nonoverlapping(bytes.as_ptr(),output,bytes.len());}
    bytes.len() as u64
}
