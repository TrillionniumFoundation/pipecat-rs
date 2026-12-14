//! Test-only original static-resource loader; no translated PCM/resampling logic.
use crate::{dtmf, AudioError};
const KEY:u32=0x80000001;
const SMALL:u32=0x80000002;
fn error(value:AudioError)->u32 {
    match value {
        AudioError::InvalidSampleRate=>0x80000003,
        AudioError::InvalidParameter("resampling ratio must be within 1/64..=64")=>0x80000005,
        AudioError::InvalidKeypadEntry(_)=>KEY,
        AudioError::SizeOverflow=>0x80000007,
        _=>0x80000006,
    }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_dtmf_asset_load(
    key:u32,rate:u32,output:*mut u8,capacity:usize,
)->u32 {
    let key=match dtmf::KeypadEntry::ALL.get(key as usize) { Some(value)=>*value,None=>return KEY };
    let pcm=match dtmf::load_dtmf_audio(key,rate) { Ok(pcm)=>pcm,Err(e)=>return error(e) };
    if pcm.len()>capacity {return SMALL;}
    if !pcm.is_empty() {unsafe{std::ptr::copy_nonoverlapping(pcm.as_ptr(),output,pcm.len());}}
    pcm.len() as u32
}
