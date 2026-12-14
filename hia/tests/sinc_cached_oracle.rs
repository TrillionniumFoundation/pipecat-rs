//! Test-only C transport for the complete original full-buffer resampler.
use crate::{resample, AudioError, PcmFormat};
const FRAME:u32=0x80000001;
const SMALL:u32=0x80000002;
const RATE:u32=0x80000003;
const CHANNELS:u32=0x80000004;
const RATIO:u32=0x80000005;
const PROFILE:u32=0x80000006;
fn error(value:AudioError)->u32 {
    match value {
        AudioError::IncompleteFrame {..}=>FRAME,
        AudioError::InvalidSampleRate=>RATE,
        AudioError::InvalidChannels=>CHANNELS,
        AudioError::InvalidParameter(_)=>RATIO,
        AudioError::SizeOverflow=>PROFILE,
        _=>0x80000007,
    }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_sinc_cached_resample(
    pointer:*const u8,length:usize,input_rate:u32,output_rate:u32,channels:u16,
    output:*mut u8,capacity:usize,
)->u32 {
    // Only the borrowed owner profile is added to original admission.
    if input_rate==0 {return RATE;}
    if channels==0 || channels>64 {return CHANNELS;}
    if let Err(e)=resample::SincResampler::new(input_rate,output_rate,channels) {return error(e);}
    if length>1048576 {return PROFILE;}
    let pcm=if length==0 {&[]} else {unsafe{std::slice::from_raw_parts(pointer,length)}};
    let format=PcmFormat::new(input_rate,channels).unwrap();
    if let Err(e)=format.validate(pcm) {return error(e);}
    // Preflight bounds only; no generated samples or alternate resampler here.
    let width=2*channels as u128;
    let target=((length as u128/width)*output_rate as u128+input_rate as u128/2)/input_rate as u128;
    let needed=target*width;
    if needed>1048576 {return PROFILE;}
    if needed>capacity as u128 {return SMALL;}
    let pcm=match resample::resample_pcm16(pcm,input_rate,output_rate,channels) {
        Ok(value)=>value,Err(e)=>return error(e),
    };
    assert_eq!(pcm.len() as u128,needed);
    if !pcm.is_empty() {unsafe{std::ptr::copy_nonoverlapping(pcm.as_ptr(),output,pcm.len());}}
    pcm.len() as u32
}
