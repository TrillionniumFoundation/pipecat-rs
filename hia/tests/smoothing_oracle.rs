include!("original_smoothing.rs");
#[no_mangle]
pub extern "C" fn original_exp_smoothing(value: u64, previous: u64, factor: u64) -> u64 {
    exp_smoothing(f64::from_bits(value), f64::from_bits(previous), f64::from_bits(factor)).to_bits()
}
#[no_mangle]
pub extern "C" fn original_smoothing_control_bits() -> u32 {
    let mut value = 0u32;
    unsafe { core::arch::asm!("stmxcsr [{p}]", p = in(reg) &mut value, options(nostack, preserves_flags)); }
    value & (0x6000 | 0x8000 | 0x40)
}
