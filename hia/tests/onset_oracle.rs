//! Test-only ABI for complete original onset.rs and source-extracted observation helpers.
#![allow(dead_code, unused_imports)]
#[derive(Debug, Clone, PartialEq)]
pub enum AudioError {
    InvalidSampleRate, InvalidChannels,
    IncompleteFrame { length: usize, frame_bytes: usize },
    EmptyAudio, InvalidParameter(&'static str), SizeOverflow, InvalidKeypadEntry(char),
}
pub type Result<T> = std::result::Result<T, AudioError>;
mod pcm { include!(env!("PIPECAT_ONSET_PCM")); }
pub use pcm::PcmFormat;
mod onset { include!(env!("PIPECAT_ONSET_SOURCE")); }
use onset::SpeechOnsetConfig;
include!(env!("PIPECAT_ONSET_EXTRACTED"));
const CHANNELS: u32 = 0x80000001;
const CONFIG: u32 = 0x80000002;
const CAPACITY: u32 = 0x80000003;
fn error(value: AudioError) -> u32 {
    match value { AudioError::InvalidChannels => CHANNELS,
                  AudioError::InvalidParameter(_) => CONFIG,
                  AudioError::SizeOverflow => 0x80000005, _ => 0x80000006 }
}
unsafe fn bytes<'a>(pointer:*const u8, length:usize)->&'a [u8] {
    if length==0 { &[] } else { std::slice::from_raw_parts(pointer,length) }
}
unsafe fn publish(result:Result<Option<usize>>, output:*mut u8, capacity:usize)->u32 {
    let value=match result {Ok(value)=>value, Err(e)=>return error(e)};
    if capacity<16 {return CAPACITY;}
    let dst=std::slice::from_raw_parts_mut(output,capacity);
    dst[..4].copy_from_slice(&(value.is_some() as u32).to_le_bytes());
    dst[4..8].fill(0);
    dst[8..16].copy_from_slice(&(value.unwrap_or(0) as u64).to_le_bytes());
    0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_onset_default(
    source:*const u8,length:usize,rate:u32,channels:u32,output:*mut u8,capacity:usize)->u32 {
    if rate!=0 && channels>u16::MAX as u32 {return CHANNELS;}
    publish(onset::detect_speech_onset(bytes(source,length),rate,channels as u16),output,capacity)
}
#[no_mangle]
pub unsafe extern "C" fn oracle_onset_config(
    source:*const u8,length:usize,rate:u32,channels:u32,
    frame_ms:u64,hop_ms:u64,threshold_db:u64,min_voiced_ms:u64,
    output:*mut u8,capacity:usize)->u32 {
    if rate!=0 && channels>u16::MAX as u32 {return CHANNELS;}
    let config=SpeechOnsetConfig {frame_ms:f64::from_bits(frame_ms),hop_ms:f64::from_bits(hop_ms),
        threshold_db:f64::from_bits(threshold_db),min_voiced_ms:f64::from_bits(min_voiced_ms)};
    publish(onset::detect_speech_onset_with_config(bytes(source,length),rate,channels as u16,config),
            output,capacity)
}
#[no_mangle]
pub unsafe extern "C" fn oracle_onset_prepared(
    source:*const u8,length:usize,rate:u32,channels:u32,frame:u64,hop:u64,minimum:u64,gate_bits:u64,
    output:*mut u8,capacity:usize)->u32 {
    if rate==0 {return publish(Ok(None),output,capacity);}
    if channels==0 || channels>32767 {return CHANNELS;}
    let gate=f64::from_bits(gate_bits);
    if frame==0 || hop==0 || minimum==0 || gate.is_nan() || gate<0.0 {return CONFIG;}
    publish(original_prepared(bytes(source,length),rate,channels as u16,
        frame as usize,hop as usize,minimum as usize,gate),output,capacity)
}
#[no_mangle]
pub unsafe extern "C" fn oracle_onset_mono(
    source:*const u8,length:usize,rate:u32,channels:u32,output:*mut u8,capacity:usize)->u32 {
    if channels==0 || channels>32767 {return CHANNELS;}
    let mono=match original_mono(bytes(source,length),rate,channels as u16) {
        Ok(v)=>v,Err(e)=>return error(e)};
    if capacity<mono.len()*8 {return CAPACITY;}
    let dst=std::slice::from_raw_parts_mut(output,capacity);
    for (index,value) in mono.iter().enumerate() {
        dst[index*8..index*8+8].copy_from_slice(&value.to_bits().to_le_bytes());
    }
    (mono.len()*8) as u32
}
#[no_mangle]
pub unsafe extern "C" fn oracle_onset_default_config(rate:u32,output:*mut u8,capacity:usize)->u32 {
    let values=match original_default_configuration(rate) {Ok(v)=>v,Err(e)=>return error(e)};
    if capacity<32 {return CAPACITY;}
    let dst=std::slice::from_raw_parts_mut(output,capacity);
    for (i,v) in values.iter().enumerate() {dst[i*8..i*8+8].copy_from_slice(&v.to_le_bytes());}
    0
}
#[no_mangle]
pub extern "C" fn oracle_onset_gate(threshold_bits:u64)->u64 {
    let config=SpeechOnsetConfig {threshold_db:f64::from_bits(threshold_bits),..Default::default()};
    original_gate(config).to_bits()
}
