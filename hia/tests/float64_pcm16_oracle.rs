//! Independent scalar binary64 oracle and test-only native-call driver.
//! This is not original Pipecat source and is never linked into production HIA.
use std::hint::black_box;
type Fast = extern "C" fn(u64, i16) -> u64;
type Convert = extern "C" fn(i64) -> u64;
type Multiply = extern "C" fn(u64, u64) -> u64;
fn raw_product(weight: u64, sample: i16) -> u64 {
    (black_box(f64::from_bits(weight)) * black_box(sample as f64)).to_bits()
}
fn canonical(bits: u64) -> u64 {
    if bits & 0x7ff0000000000000 == 0x7ff0000000000000 && bits & 0xfffffffffffff != 0 {
        0x7ff8000000000000
    } else { bits }
}
#[no_mangle]
pub extern "C" fn oracle_pcm16(weight: u64, sample: i16) -> u64 { raw_product(weight, sample) }
#[no_mangle]
#[allow(deprecated)]
pub extern "C" fn oracle_pcm16_mxcsr() -> u32 {
    unsafe { std::arch::x86_64::_mm_getcsr() }
}
unsafe fn check(index: u64, weight: u64, sample: i16,
    fast: Fast, convert: Convert, multiply: Multiply, report: *mut u64) -> u32 {
    let actual = fast(weight, sample);
    let previous = multiply(weight, convert(sample as i64));
    let raw = raw_product(weight, sample);
    let expected = canonical(raw);
    let status = if actual != previous { 1 } else if actual != expected { 2 } else { 0 };
    if status != 0 {
        let fields = [status as u64, index, weight, sample as u16 as u64,
            actual, previous, raw, expected];
        std::slice::from_raw_parts_mut(report, 8).copy_from_slice(&fields);
    }
    status
}
#[no_mangle]
pub unsafe extern "C" fn oracle_pcm16_exhaustive(weight: u64,
    fast: Fast, convert: Convert, multiply: Multiply, report: *mut u64) -> u32 {
    for pattern in 0..65536u32 {
        let status = check(pattern as u64, weight, pattern as u16 as i16,
            fast, convert, multiply, report);
        if status != 0 { return status; }
    }
    0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_pcm16_batch(weights: *const u64, samples: *const i16,
    count: usize, fast: Fast, convert: Convert, multiply: Multiply, report: *mut u64) -> u32 {
    let weights = std::slice::from_raw_parts(weights, count);
    let samples = std::slice::from_raw_parts(samples, count);
    for (index, (&weight, &sample)) in weights.iter().zip(samples).enumerate() {
        let status = check(index as u64, weight, sample, fast, convert, multiply, report);
        if status != 0 { return status; }
    }
    0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_pcm16_benchmark(weights: *const u64, samples: *const i16,
    count: usize, rounds: u64, mode: u32, fast: Fast, convert: Convert, multiply: Multiply) -> u64 {
    let weights = std::slice::from_raw_parts(weights, count);
    let samples = std::slice::from_raw_parts(samples, count);
    let mut checksum = 0x6a09e667f3bcc909u64;
    if mode == 0 {
        for _ in 0..rounds {
            for (&weight, &sample) in weights.iter().zip(samples) {
                let value = fast(black_box(weight), black_box(sample));
                checksum = checksum.wrapping_mul(0x9e3779b185ebca87) ^ value;
            }
        }
    } else {
        for _ in 0..rounds {
            for (&weight, &sample) in weights.iter().zip(samples) {
                let value = multiply(black_box(weight), convert(black_box(sample as i64)));
                checksum = checksum.wrapping_mul(0x9e3779b185ebca87) ^ value;
            }
        }
    }
    black_box(checksum)
}
