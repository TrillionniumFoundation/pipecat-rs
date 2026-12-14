// Test-only independent Rust/hardware binary64 oracle. Never linked into HIA.
#[no_mangle]
pub extern "C" fn oracle_add(a: u64, b: u64) -> u64 { (f64::from_bits(a) + f64::from_bits(b)).to_bits() }
#[no_mangle]
pub extern "C" fn oracle_sub(a: u64, b: u64) -> u64 { (f64::from_bits(a) - f64::from_bits(b)).to_bits() }
#[no_mangle]
pub extern "C" fn oracle_mul(a: u64, b: u64) -> u64 { (f64::from_bits(a) * f64::from_bits(b)).to_bits() }
#[no_mangle]
pub extern "C" fn oracle_div(a: u64, b: u64) -> u64 { (f64::from_bits(a) / f64::from_bits(b)).to_bits() }
#[no_mangle]
pub extern "C" fn oracle_from_u64(a: u64) -> u64 { (a as f64).to_bits() }
#[no_mangle]
pub extern "C" fn oracle_from_i64(a: i64) -> u64 { (a as f64).to_bits() }
#[no_mangle]
pub extern "C" fn oracle_to_u64(a: u64) -> u64 { f64::from_bits(a) as u64 }
#[no_mangle]
pub extern "C" fn oracle_to_i64(a: u64) -> i64 { f64::from_bits(a) as i64 }
#[no_mangle]
pub extern "C" fn oracle_compare(a: u64, b: u64) -> u32 {
    match f64::from_bits(a).partial_cmp(&f64::from_bits(b)) {
        Some(core::cmp::Ordering::Less) => 0,
        Some(core::cmp::Ordering::Equal) => 1,
        Some(core::cmp::Ordering::Greater) => 2,
        None => 3,
    }
}
#[no_mangle]
pub extern "C" fn oracle_is_finite(a: u64) -> u32 { f64::from_bits(a).is_finite() as u32 }
#[no_mangle]
pub extern "C" fn oracle_mxcsr() -> u32 {
    let mut value = 0u32;
    unsafe { core::arch::asm!("stmxcsr [{p}]", p = in(reg) &mut value, options(nostack, preserves_flags)); }
    value
}

