//! Test-only independent hardware binary64 add oracle and native-call driver.
//! No production HIA module links this Rust code.
use std::hint::black_box;
type Add = extern "C" fn(u64, u64) -> u64;
fn raw_add(a: u64, b: u64) -> u64 {
    (black_box(f64::from_bits(a)) + black_box(f64::from_bits(b))).to_bits()
}
fn canonical(bits: u64) -> u64 {
    if bits & 0x7ff0000000000000 == 0x7ff0000000000000 && bits & 0xfffffffffffff != 0 {
        0x7ff8000000000000
    } else { bits }
}
#[no_mangle]
pub extern "C" fn oracle_accum(a: u64, b: u64) -> u64 { raw_add(a,b) }
#[no_mangle]
#[allow(deprecated)]
pub extern "C" fn oracle_accum_mxcsr() -> u32 {
    unsafe { std::arch::x86_64::_mm_getcsr() }
}
unsafe fn report_failure(index: u64,a: u64,b: u64,actual: u64,previous: u64,raw: u64,
    report: *mut u64) -> u32 {
    let expected=canonical(raw);
    let status=if actual!=previous {1} else if actual!=expected {2} else {0};
    if status!=0 {
        std::slice::from_raw_parts_mut(report,8).copy_from_slice(
            &[status as u64,index,a,b,actual,previous,raw,expected]);
    }
    status
}
#[no_mangle]
pub unsafe extern "C" fn oracle_accum_batch(left: *const u64,right: *const u64,
    count: usize,fast: Add,previous: Add,report: *mut u64) -> u32 {
    let left=std::slice::from_raw_parts(left,count);
    let right=std::slice::from_raw_parts(right,count);
    for (index,(&a,&b)) in left.iter().zip(right).enumerate() {
        let status=report_failure(index as u64,a,b,fast(a,b),previous(a,b),raw_add(a,b),report);
        if status!=0 {return status;}
    }
    0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_accum_chain(terms: *const u64,count: usize,initial: u64,
    fast: Add,previous: Add,report: *mut u64,output: *mut u64) -> u32 {
    let terms=std::slice::from_raw_parts(terms,count);
    let (mut actual,mut old,mut hardware)=(initial,initial,initial);
    for (index,&term) in terms.iter().enumerate() {
        let before=actual;
        actual=fast(actual,term);
        old=previous(old,term);
        let raw=raw_add(hardware,term);
        hardware=canonical(raw);
        let status=report_failure(index as u64,before,term,actual,old,raw,report);
        if status!=0 {return status;}
    }
    *output=actual;
    0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_accum_benchmark(left: *const u64,right: *const u64,
    count: usize,rounds: u64,mode: u32,fast: Add,previous: Add) -> u64 {
    let left=std::slice::from_raw_parts(left,count);
    let right=std::slice::from_raw_parts(right,count);
    let function=if mode==0 {fast} else {previous};
    let mut checksum=0x6a09e667f3bcc909u64;
    for _ in 0..rounds {
        for (&a,&b) in left.iter().zip(right) {
            let value=function(black_box(a),black_box(b));
            checksum=checksum.wrapping_mul(0x9e3779b185ebca87)^value;
        }
    }
    black_box(checksum)
}
