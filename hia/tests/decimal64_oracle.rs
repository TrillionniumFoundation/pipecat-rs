//! Test-only finite-decimal and original AudioHook position boundaries.
#[derive(Debug)]
pub enum ProtocolError { InvalidField(&'static str) }
include!("position.rs");
unsafe fn bytes<'a>(p:*const u8,n:usize)-> &'a [u8] {
    if n==0 {&[]} else {std::slice::from_raw_parts(p,n)}
}
#[no_mangle]
pub unsafe extern "C" fn decimal64_original(data:*const u8,n:usize,out:*mut u8)->u32 {
    let text=match std::str::from_utf8(bytes(data,n)){Ok(v)=>v,Err(_)=>return 0x80000001};
    let value=match text.parse::<f64>(){Ok(v) if v.is_finite()=>v,_=>return 0x80000001};
    std::ptr::copy_nonoverlapping(value.to_bits().to_le_bytes().as_ptr(),out,8);0
}
#[no_mangle]
pub unsafe extern "C" fn audiohook_position_original(data:*const u8,n:usize,out:*mut u8)->u32 {
    let text=match std::str::from_utf8(bytes(data,n)){Ok(v)=>v,Err(_)=>return 0x80000001};
    let value=match parse_position(text){Ok(v)=>v,Err(_)=>return 0x80000001};
    std::ptr::copy_nonoverlapping(value.to_bits().to_le_bytes().as_ptr(),out,8);0
}
#[no_mangle]
pub unsafe extern "C" fn audiohook_position_format_original(bits:u64,out:*mut u8,capacity:usize)->u32 {
    let value=f64::from_bits(bits);
    if !value.is_finite() || value<0.0{return 0x80000001;}
    let text=format_position(value);
    if text.len()>capacity{return 0x80000002;}
    std::ptr::copy_nonoverlapping(text.as_ptr(),out,text.len());text.len() as u32
}

