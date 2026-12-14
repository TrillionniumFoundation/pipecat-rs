//! Test-only adapter executing the original PCM, decoder and SincResampler sources.
#![allow(dead_code, unused_imports)]
#[derive(Debug, Clone, PartialEq)]
pub enum AudioError {
    InvalidSampleRate,
    InvalidChannels,
    IncompleteFrame { length: usize, frame_bytes: usize },
    EmptyAudio,
    InvalidParameter(&'static str),
    SizeOverflow,
    InvalidKeypadEntry(char),
}
pub type Result<T> = std::result::Result<T, AudioError>;
mod pcm { include!(env!("PIPECAT_SINC_PCM")); }
pub use pcm::{PcmFormat, decode_pcm16_le, encode_pcm16_le};
mod stream {
    include!(env!("PIPECAT_SINC_STREAM"));
    impl PcmStreamDecoder {
        pub fn oracle_pending(&self) -> &[u8] { &self.pending }
    }
}
pub use stream::PcmStreamDecoder;
mod resample {
    include!(env!("PIPECAT_SINC_RESAMPLE"));
    impl SincResampler {
        pub fn oracle_snapshot(&self) -> Vec<u8> {
            let (center, fraction) = self.position();
            let words = [
                self.input.sample_rate() as u64, self.output_rate as u64,
                self.input.channels() as u64, self.cutoff.to_bits(), self.radius,
                self.latency_frames() as u64, self.buffered_frames() as u64,
                self.pending_bytes() as u64, self.base_frame, self.total_frames,
                self.next_output, center, fraction.to_bits(), self.first.len() as u64,
            ];
            let mut out: Vec<u8> = words.into_iter().flat_map(u64::to_le_bytes).collect();
            out.extend(self.first.iter().flat_map(|s| s.to_le_bytes()));
            out.extend_from_slice(self.decoder.oracle_pending());
            out.extend(self.samples.iter().flat_map(|s| s.to_le_bytes()));
            out
        }
    }
}
use resample::SincResampler;

const FRAME: u32 = 0x80000001;
const CAPACITY: u32 = 0x80000002;
const RATE: u32 = 0x80000003;
const CHANNELS: u32 = 0x80000004;
const RATIO: u32 = 0x80000005;
const OVERFLOW: u32 = 0x80000006;
fn error(value: AudioError) -> u32 {
    match value {
        AudioError::IncompleteFrame { .. } => FRAME,
        AudioError::InvalidSampleRate => RATE,
        AudioError::InvalidChannels => CHANNELS,
        AudioError::InvalidParameter(_) => RATIO,
        AudioError::SizeOverflow => OVERFLOW,
        _ => 0x80000007,
    }
}
unsafe fn input<'a>(pointer: *const u8, length: usize) -> &'a [u8] {
    if length == 0 { &[] } else { unsafe { std::slice::from_raw_parts(pointer, length) } }
}
#[no_mangle]
pub extern "C" fn oracle_sinc_admission(input_rate: u32, output_rate: u32, channels: u16) -> u32 {
    match SincResampler::new(input_rate, output_rate, channels) {
        Ok(_) => 0,
        Err(value) => error(value),
    }
}
#[no_mangle]
pub extern "C" fn oracle_sinc_new(input_rate: u32, output_rate: u32, channels: u16) -> *mut SincResampler {
    match SincResampler::new(input_rate, output_rate, channels) {
        Ok(value) => Box::into_raw(Box::new(value)),
        Err(_) => std::ptr::null_mut(),
    }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_sinc_drop(state: *mut SincResampler) {
    if !state.is_null() { unsafe { drop(Box::from_raw(state)); } }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_sinc_process(
    state: *mut SincResampler, bytes: *const u8, length: usize,
    output: *mut u8, capacity: usize,
) -> u32 {
    let mut candidate = unsafe { (&*state).clone() };
    let result = candidate.process(unsafe { input(bytes, length) });
    match result {
        Ok(value) => {
            if value.len() > capacity { return CAPACITY; }
            if !value.is_empty() { unsafe { std::ptr::copy_nonoverlapping(value.as_ptr(), output, value.len()); } }
            unsafe { *state = candidate; }
            value.len() as u32
        }
        Err(value) => error(value),
    }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_sinc_flush(state: *mut SincResampler, output: *mut u8, capacity: usize) -> u32 {
    let mut candidate = unsafe { (&*state).clone() };
    match candidate.flush() {
        Ok(value) => {
            if value.len() > capacity { return CAPACITY; }
            if !value.is_empty() { unsafe { std::ptr::copy_nonoverlapping(value.as_ptr(), output, value.len()); } }
            unsafe { *state = candidate; }
            value.len() as u32
        }
        Err(value) => error(value),
    }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_sinc_reset(state: *mut SincResampler) {
    unsafe { (&mut *state).reset(); }
}
#[no_mangle]
pub unsafe extern "C" fn oracle_sinc_snapshot(state: *mut SincResampler, output: *mut u8, capacity: usize) -> u32 {
    let value = unsafe { (&*state).oracle_snapshot() };
    if value.len() > capacity { return CAPACITY; }
    unsafe { std::ptr::copy_nonoverlapping(value.as_ptr(), output, value.len()); }
    value.len() as u32
}
#[no_mangle]
pub extern "C" fn oracle_sinc_sin(bits: u64) -> u64 { f64::from_bits(bits).sin().to_bits() }
#[no_mangle]
pub extern "C" fn oracle_sinc_cos(bits: u64) -> u64 { f64::from_bits(bits).cos().to_bits() }
#[no_mangle]
pub extern "C" fn oracle_sinc_round(bits: u64) -> i16 {
    f64::from_bits(bits).round().clamp(-32768.0, 32767.0) as i16
}

