//! C transport around complete unchanged original TextSegmentMap and its dependencies.
mod alnum_utils;
mod markup_utils;
mod unicode_categories;
mod text_segment_map;
mod string;
use text_segment_map::{AlignmentError,AlignmentLimits,TextSegment,TextSegmentMap};
const E_UTF8:u32=0x80000001;
const E_SMALL:u32=0x80000002;
const E_PROFILE:u32=0x80000003;
const E_ARGUMENT:u32=0x80000004;
fn error(e:AlignmentError)->u32 {match e {
 AlignmentError::InvalidLimits=>0x80000010,
 AlignmentError::LimitExceeded("text bytes")=>0x80000011,
 AlignmentError::LimitExceeded("tokens")=>0x80000012,
 AlignmentError::LimitExceeded("segments")=>0x80000013,
 AlignmentError::LimitExceeded("word bytes")=>0x80000014,
 AlignmentError::LimitExceeded("diff work")=>0x80000015,
 AlignmentError::InvalidSegments=>0x80000016,
 AlignmentError::UnalignedLlmText=>0x80000017,
 _=>E_ARGUMENT,
}}
fn get(p:&[u8],i:usize)->Result<usize,u32>{
 let b=p.get(i..i+8).ok_or(E_ARGUMENT)?; Ok(u64::from_le_bytes(b.try_into().unwrap()) as usize)
}
fn text(p:&[u8],i:usize,n:usize)->Result<&str,u32>{
 let b=p.get(i..i.checked_add(n).ok_or(E_ARGUMENT)?).ok_or(E_ARGUMENT)?;
 std::str::from_utf8(b).map_err(|_|E_UTF8)
}
fn construct(p:&[u8])->Result<TextSegmentMap,u32>{
 if p.len()<136 || get(p,0)?!=0x31504d53 || get(p,8)?>1 || get(p,16)?>1 {return Err(E_ARGUMENT);}
 let limits=AlignmentLimits{max_text_bytes:get(p,24)?,max_tokens:get(p,32)?,max_segments:get(p,40)?,max_word_bytes:get(p,48)?,max_diff_work:get(p,56)?,lookahead_words:get(p,64)?};
 if limits.max_text_bytes>65536 || limits.max_tokens>4096 || limits.max_segments>4096 || limits.max_word_bytes>4096 || limits.max_diff_work>4000000 || limits.lookahead_words>4096 {return Err(E_PROFILE);}
 let tts=text(p,get(p,72)?,get(p,80)?)?;
 let original=text(p,get(p,88)?,get(p,96)?)?;
 let llm=if get(p,16)?==0 {None} else {Some(text(p,get(p,104)?,get(p,112)?)?)};
 if get(p,8)?==0 {
  if get(p,128)?!=0 {return Err(E_ARGUMENT);}
  TextSegmentMap::new(tts,original,llm,limits).map_err(error)
 } else {
  let n=get(p,128)?; if n>4096{return Err(E_PROFILE);}
  let base=get(p,120)?; let mut segments=Vec::with_capacity(n);let mut referenced=0usize;
  for i in 0..n {let at=base+i*48;
   let a=get(p,at)?;let an=get(p,at+8)?;
   if a>p.len() || an>p.len()-a{return Err(E_ARGUMENT);}
   referenced+=an;if referenced>131072{return Err(E_PROFILE);}
   let original=text(p,a,an)?.to_owned();
   let b=get(p,at+16)?;let bn=get(p,at+24)?;
   if b>p.len() || bn>p.len()-b{return Err(E_ARGUMENT);}
   referenced+=bn;if referenced>131072{return Err(E_PROFILE);}
   segments.push(TextSegment{
   original,
   tts:text(p,b,bn)?.into(),
   original_start:get(p,at+32)?,original_end:get(p,at+40)?,
  });}
  TextSegmentMap::from_segments(tts,original,llm,segments,limits).map_err(error)
 }
}
unsafe fn input<'a>(p:*const u8,n:usize)->Result<&'a [u8],u32>{
 if n>1048576{return Err(E_PROFILE);}if n!=0&&p.is_null(){return Err(E_ARGUMENT);}
 Ok(if n==0 {&[]} else {std::slice::from_raw_parts(p,n)})
}
#[no_mangle]
pub unsafe extern "C" fn oracle_segment_create(p:*const u8,n:usize,out:*mut usize)->u32{
 if out.is_null(){return E_ARGUMENT;}
 let p=match input(p,n){Ok(p)=>p,Err(e)=>return e};
 match construct(p){Ok(m)=>{*out=Box::into_raw(Box::new(m)) as usize;0},Err(e)=>e}
}
#[no_mangle]
pub unsafe extern "C" fn oracle_segment_drop(handle:usize){if handle!=0{drop(Box::from_raw(handle as *mut TextSegmentMap));}}
#[no_mangle]
pub unsafe extern "C" fn oracle_segment_event(handle:usize,operation:u32,p:*const u8,n:usize)->u32{
 if handle==0{return E_ARGUMENT;}
 let p=match input(p,n){Ok(p)=>p,Err(e)=>return e};
 let word=match std::str::from_utf8(p){Ok(t)=>t,Err(_)=>return E_UTF8};
 let m=&mut *(handle as *mut TextSegmentMap);
 match operation {
 0=>m.advance_word(word).map_or_else(error,|_|0),
 1=>{m.reset();0},
 2=>m.word_belongs_current_segment(word).map_or_else(error,u32::from),
 _=>E_ARGUMENT
 }
}
fn number(out:&mut Vec<u8>,n:usize){out.extend_from_slice(&(n as u64).to_le_bytes());}
fn snapshot(m:&TextSegmentMap)->Vec<u8>{
 let mut o=Vec::new();
 let last=m.last_completed_segment().map(|s|m.segments().iter().position(|t|std::ptr::eq(s,t)).unwrap()).unwrap_or(usize::MAX);
 for n in [m.raw_pos(),m.user_facing_pos(),m.llm_pos(),m.llm_reported_pos(),last,usize::from(m.last_overflow().is_some()),m.last_overflow().map_or(0,str::len),m.last_leading_duplicate(),usize::from(m.last_resynchronized()),usize::from(m.in_transformed_segment()),usize::from(m.is_complete()),m.segments().len(),m.tts_text().len(),m.original_text().len(),m.llm_text().len(),1] {number(&mut o,n);}
 o.extend_from_slice(m.tts_text().as_bytes());o.extend_from_slice(m.original_text().as_bytes());o.extend_from_slice(m.llm_text().as_bytes());
 for s in m.segments(){
  for n in [s.original_start,s.original_end,usize::from(s.is_transformed()),s.tts_alnum_count(),s.original_alnum_count(),s.original.len(),s.tts.len()]{number(&mut o,n);}
  o.extend_from_slice(s.original.as_bytes());o.extend_from_slice(s.tts.as_bytes());
 }
 o.extend_from_slice(m.last_overflow().unwrap_or("").as_bytes());o
}
#[no_mangle]
pub unsafe extern "C" fn oracle_segment_snapshot(handle:usize,out:*mut u8,cap:usize)->u32{
 if handle==0{return E_ARGUMENT;}if cap>1048576{return E_PROFILE;}
 let b=snapshot(&*(handle as *mut TextSegmentMap));if b.len()>cap{return E_SMALL;}
 if !b.is_empty(){if out.is_null(){return E_ARGUMENT;}std::ptr::copy_nonoverlapping(b.as_ptr(),out,b.len());}
 b.len() as u32
}
