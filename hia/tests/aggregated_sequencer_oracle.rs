//! Test-only observation of the complete unchanged original text crate.
//! Context/segment identities are issued by public methods and compared using
//! their real opaque equality. No private fields or transition rules are copied.
use pipecat_text::{AggregatedFrameSequencer,AlignmentLimits,ContextId,SegmentId,
    SequencerEvent,SequencerLimits,WordCompletion};
use serde_json::{json,Value};
use std::collections::{BTreeMap,HashSet};
use std::sync::Mutex;
static OBSERVATION_LOCK:Mutex<()>=Mutex::new(());
fn n(v:&Value,k:&str)->Result<u64,String>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("{k} must be u64"))}
fn s<'a>(v:&'a Value,k:&str)->Result<&'a str,String>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("{k} must be string"))}
fn b(v:&Value,k:&str)->Result<bool,String>{v.get(k).and_then(Value::as_bool).ok_or_else(||format!("{k} must be bool"))}
fn optional<'a>(v:&'a Value,k:&str)->Result<Option<&'a str>,String>{match v.get(k){
    None|Some(Value::Null)=>Ok(None),Some(Value::String(x))=>Ok(Some(x)),_=>Err(format!("{k} must be optional string"))}}
fn limits(v:&Value)->Result<SequencerLimits,String>{
    let a=v.get("limits").and_then(Value::as_array).filter(|a|a.len()==9).ok_or("nine limits required")?;
    let x=a.iter().map(|v|v.as_u64().map(|n|n as usize).ok_or("invalid limit"))
        .collect::<Result<Vec<_>,_>>()?;
    Ok(SequencerLimits{max_contexts:x[0],max_slots:x[1],max_pending_text_bytes:x[2],
        alignment:AlignmentLimits{max_text_bytes:x[3],max_tokens:x[4],max_segments:x[5],
            max_word_bytes:x[6],max_diff_work:x[7],lookahead_words:x[8]}})
}
fn completion(c:&WordCompletion)->Value{json!({"generation":c.generation,"word":c.word,
    "overflow":c.overflow,"source_text":c.source_text,"source_span":c.source_span.map(|s|[s.start,s.end]),
    "display_pos":c.display_pos,"raw_pos":c.raw_pos,"complete":c.complete,
    "suppress_in_context":c.suppress_in_context,"evidence":format!("{:?}",c.evidence)})}
type Contexts=Vec<(String,usize,ContextId)>;
type Segments=Vec<(usize,SegmentId)>;
fn context_id(id:ContextId,contexts:&Contexts)->Result<Value,String>{
    let (_,owner,actual)=contexts.iter().find(|(_,_,value)|*value==id).ok_or("unissued event context")?;
    Ok(json!({"owner":owner,"generation":actual.generation(),"serial":actual.serial()}))
}
fn segment_id(id:SegmentId,segments:&Segments)->Result<Value,String>{
    let (owner,actual)=segments.iter().find(|(_,value)|*value==id).ok_or("unissued event segment")?;
    Ok(json!({"owner":owner,"generation":actual.generation(),"serial":actual.serial()}))
}
fn events(values:Vec<SequencerEvent>,contexts:&Contexts,segments:&Segments)->Result<Vec<Value>,String>{
    values.into_iter().map(|event|Ok(match event{
        SequencerEvent::Word{context,segment,pts_ns,completion:c,append_to_context,includes_inter_frame_spaces}=>{
            json!({"kind":"word","context":context_id(context,contexts)?,"segment":segment_id(segment,segments)?,
                "pts":pts_ns,"completion":completion(&c),"append":append_to_context,"spaces":includes_inter_frame_spaces})},
        SequencerEvent::Unreported{context,segment,pts_ns,completion:c,append_to_context,includes_inter_frame_spaces}=>{
            json!({"kind":"unreported","context":context_id(context,contexts)?,"segment":segment_id(segment,segments)?,
                "pts":pts_ns,"completion":completion(&c),"append":append_to_context,"spaces":includes_inter_frame_spaces})},
        SequencerEvent::Skipped{context,segment,text,raw_text,transport_destination,pts_ns}=>
            json!({"kind":"skipped","context":context_id(context,contexts)?,"segment":segment_id(segment,segments)?,
                "text":text,"raw_text":raw_text,"destination":transport_destination,"pts":pts_ns}),
        SequencerEvent::UnmatchedWord{context,word,pts_ns}=>
            json!({"kind":"unmatched","context":context_id(context,contexts)?,"word":word,"pts":pts_ns})
    })).collect()
}
fn snapshots(sequencers:&[Option<AggregatedFrameSequencer>],count:&mut u64)->Vec<Value>{
    sequencers.iter().map(|s|match s{None=>Value::Null,Some(s)=>{*count+=1;
        json!({"generation":s.generation(),"pending_slots":s.pending_slots(),
            "pending_text_bytes":s.pending_text_bytes(),"live_contexts":s.live_contexts()})}}).collect()
}
fn observe(input:&Value)->Result<Value,String>{
    let specs=input.get("instances").and_then(Value::as_array).ok_or("instances must be array")?;
    let ops=input.get("operations").and_then(Value::as_array).ok_or("operations must be array")?;
    if specs.is_empty()||specs.len()>64||ops.len()>16384{return Err("test transport profile exceeded".into());}
    let mut sequencers=Vec::new();let mut constructors=Vec::new();
    for spec in specs{
        match AggregatedFrameSequencer::new(n(spec,"generation")?,limits(spec)?){
            Ok(value)=>{sequencers.push(Some(value));constructors.push(json!({"ok":true}));},
            Err(error)=>{sequencers.push(None);constructors.push(json!({"ok":false,"error":format!("{error:?}")}));}
        }
    }
    let mut contexts:Contexts=Vec::new();let mut segments:Segments=Vec::new();
    let mut snapshot_count=0;let mut methods:BTreeMap<String,u64>=BTreeMap::new();
    let initial=snapshots(&sequencers,&mut snapshot_count);let mut observations=Vec::new();let mut emitted=0;
    for operation in ops{
        let owner=n(operation,"owner")? as usize;let op=s(operation,"op")?;
        let seq=sequencers.get_mut(owner).and_then(Option::as_mut).ok_or("operation selects missing instance")?;
        let context=if matches!(op,"spoken"|"skipped"|"word"|"close"){
            let handle=s(operation,"context")?;
            Some(contexts.iter().find(|(name,_,_)|name==handle).ok_or("operation selects unissued context")?.2)
        }else{None};
        if op!="snapshot"{*methods.entry(op.into()).or_default()+=1;}
        let result:Result<Value,pipecat_text::AlignmentError>=match op{
            "open"=>{
                let handle=s(operation,"handle")?;
                if contexts.iter().any(|(name,_,_)|name==handle){return Err("duplicate context handle".into());}
                seq.open_context(b(operation,"append")?).map(|id|{
                    contexts.push((handle.into(),owner,id));
                    json!({"ok":true,"id":{"owner":owner,"generation":id.generation(),"serial":id.serial()}})
                })},
            "spoken"=>seq.register_spoken(context.unwrap(),s(operation,"tts")?,s(operation,"display")?,
                s(operation,"llm")?,b(operation,"spaces")?).map(|id|{
                    segments.push((owner,id));json!({"ok":true,"id":{"owner":owner,"generation":id.generation(),"serial":id.serial()}})
                }),
            "skipped"=>seq.register_skipped(context.unwrap(),s(operation,"text")?,s(operation,"raw_text")?,
                optional(operation,"destination")?).map(|(id,out)|{
                    segments.push((owner,id));let out=events(out,&contexts,&segments).expect("original emitted an unissued identity");
                    emitted+=out.len();json!({"ok":true,"id":{"owner":owner,"generation":id.generation(),"serial":id.serial()},"events":out})}),
            "word"=>seq.process_word(context.unwrap(),s(operation,"word")?,n(operation,"pts")?,b(operation,"spaces")?)
                .map(|out|{let out=events(out,&contexts,&segments).expect("original emitted an unissued identity");
                    emitted+=out.len();json!({"ok":true,"events":out})}),
            "close"=>seq.close_context(context.unwrap(),n(operation,"pts")?).map(|out|{
                let out=events(out,&contexts,&segments).expect("original emitted an unissued identity");
                emitted+=out.len();json!({"ok":true,"events":out})}),
            "interrupt"=>seq.interrupt().map(|generation|json!({"ok":true,"value":generation})),
            "snapshot"=>Ok(json!({"ok":true})),
            _=>return Err("unknown operation".into())};
        let result=result.unwrap_or_else(|error|json!({"ok":false,"error":format!("{error:?}")}));
        observations.push(json!({"owner":owner,"op":op,"result":result,"state":snapshots(&sequencers,&mut snapshot_count)}));
    }
    let final_state=snapshots(&sequencers,&mut snapshot_count);
    let unique_contexts=contexts.iter().map(|(_,_,id)|*id).collect::<HashSet<_>>().len();
    let unique_segments=segments.iter().map(|(_,id)|*id).collect::<HashSet<_>>().len();
    let context_rows=contexts.iter().map(|(name,owner,id)|json!({"handle":name,"owner":owner,
        "generation":id.generation(),"serial":id.serial()})).collect::<Vec<_>>();
    let segment_rows=segments.iter().map(|(owner,id)|json!({"owner":owner,"generation":id.generation(),"serial":id.serial()})).collect::<Vec<_>>();
    Ok(json!({"constructors":constructors,"initial":initial,"operations":observations,"final":final_state,
        "identities":{"contexts":context_rows,"segments":segment_rows,"unique_contexts":unique_contexts,"unique_segments":unique_segments},
        "execution":{"new":specs.len(),"methods":methods,"snapshots":snapshot_count,"getter_calls":snapshot_count*4,
            "emitted_events":emitted,"contexts_issued":contexts.len(),"segments_issued":segments.len()}}))
}
#[no_mangle]
pub unsafe extern "C" fn oracle_aggregated_sequencer(source:*const u8,length:u64,output:*mut u8,capacity:u64)->u64{
    const LIMIT:u64=64*1024*1024;
    if length>LIMIT||(length!=0&&source.is_null()){return u64::MAX;}
    let _lock=OBSERVATION_LOCK.lock().unwrap();
    let input=if length==0{&[][..]}else{std::slice::from_raw_parts(source,length as usize)};
    let result=serde_json::from_slice::<Value>(input).map_err(|e|e.to_string()).and_then(|v|observe(&v))
        .unwrap_or_else(|error|json!({"input_error":error}));
    let bytes=serde_json::to_vec(&result).unwrap();if bytes.len() as u64>LIMIT{return u64::MAX;}
    if !output.is_null(){if capacity<bytes.len() as u64{return u64::MAX-1;}
        std::ptr::copy_nonoverlapping(bytes.as_ptr(),output,bytes.len());}
    bytes.len() as u64
}
