//! Test-only transport to the complete pinned serde_json and zmij crates.
use serde_json::Number;
const BAD_TAG:u32=0x80000801;
const BAD_VALUE:u32=0x80000802;
const SMALL:u32=0x80000803;
fn value(tag:u32,bits:u64)->Result<Vec<u8>,u32>{
    if tag==0 {return Ok(serde_json::to_vec(&f64::from_bits(bits)).unwrap());}
    let n=match tag {
        1=>Number::from(bits),
        2 if (bits as i64)<0=>Number::from(bits as i64),
        2=>return Err(BAD_VALUE),
        3=>Number::from_f64(f64::from_bits(bits)).ok_or(BAD_VALUE)?,
        _=>return Err(BAD_TAG),
    };
    Ok(serde_json::to_vec(&n).unwrap())
}
#[no_mangle]
pub unsafe extern "C" fn oracle_json_number_format(tag:u32,bits:u64,out:*mut u8,capacity:usize)->u32{
    let bytes=match value(tag,bits){Ok(bytes)=>bytes,Err(e)=>return e};
    if capacity<bytes.len(){return SMALL;}
    if !bytes.is_empty(){std::ptr::copy_nonoverlapping(bytes.as_ptr(),out,bytes.len());}
    bytes.len() as u32
}
#[no_mangle]
pub extern "C" fn oracle_json_format_scalar(bits:u64)->u64 {
    // A compile-time/direct dependency check; production never calls this.
    let mut buffer=zmij::Buffer::new();
    buffer.format(f64::from_bits(bits)).len() as u64
}
