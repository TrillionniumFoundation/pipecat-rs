#[no_mangle]
pub extern "C" fn original_f64_sqrt(value:u64)->u64 {
    f64::from_bits(value).sqrt().to_bits()
}
#[no_mangle]
pub extern "C" fn original_sqrt_control_bits()->u32 {
    let mut value=0u32;
    unsafe { core::arch::asm!("stmxcsr [{p}]",p=in(reg) &mut value,options(nostack,preserves_flags)); }
    value & (0x6000 | 0x8000 | 0x40)
}
