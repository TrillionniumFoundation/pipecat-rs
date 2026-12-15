//! Test transport: the unchanged serde_json::from_slice::<Value> owns parsing.
use serde_json::Value;
const SMALL:u64=0x80000b01;
const LIMIT:u64=0x80000b03;
const MAX:usize=1<<20;
fn put32(row:&mut [u8;48],at:usize,n:u32){row[at..at+4].copy_from_slice(&n.to_le_bytes());}
fn string(pool:&mut Vec<u8>,s:&str)->(u32,u32){
 if s.is_empty(){return (0,0)}
 let offset=pool.len() as u32;pool.extend_from_slice(s.as_bytes());(offset,s.len() as u32)
}
fn flatten(v:&Value,parent:u32,key:Option<&str>,rows:&mut Vec<[u8;48]>,pool:&mut Vec<u8>){
 let index=rows.len();let mut row=[0u8;48];put32(&mut row,4,parent);
 if let Some(key)=key {let (at,len)=string(pool,key);put32(&mut row,24,at);put32(&mut row,28,len);}
 match v {
  Value::Null=>{},
  Value::Bool(b)=>{put32(&mut row,0,1);row[32..40].copy_from_slice(&(*b as u64).to_le_bytes());},
  Value::Number(n)=>{
   let (tag,bits)=if let Some(v)=n.as_u64(){(2,v)}else if let Some(v)=n.as_i64(){(3,v as u64)}else{(4,n.as_f64().unwrap().to_bits())};
   put32(&mut row,0,tag);row[32..40].copy_from_slice(&bits.to_le_bytes());
  },
  Value::String(s)=>{put32(&mut row,0,5);let(at,len)=string(pool,s);put32(&mut row,16,at);put32(&mut row,20,len);},
  Value::Array(v)=>{put32(&mut row,0,6);put32(&mut row,12,v.len() as u32);},
  Value::Object(v)=>{put32(&mut row,0,7);put32(&mut row,12,v.len() as u32);},
 }
 rows.push(row);
 match v {
  Value::Array(values)=>for value in values{flatten(value,index as u32,None,rows,pool)},
  Value::Object(values)=>for (key,value) in values{flatten(value,index as u32,Some(key),rows,pool)},
  _=>{},
 }
 let end=rows.len() as u32;put32(&mut rows[index],8,end);
}
// Record lexical metadata only after actual serde accepted the document.
fn tokens(source:&[u8])->usize{
 let mut i=0;let mut n=0;
 while i<source.len(){match source[i]{
  b'"'=>{n+=1;i+=1;while source[i]!=b'"'{if source[i]==b'\\'{i+=1}i+=1}i+=1;},
  b'{'|b'['=>{n+=1;i+=1},
  b't'|b'n'=>{n+=1;i+=4},b'f'=>{n+=1;i+=5},
  b'-'|b'0'..=b'9'=>{n+=1;i+=1;while i<source.len()&&b"0123456789eE+-.".contains(&source[i]){i+=1}},
  _=>i+=1,
 }}n
}
fn error(e:serde_json::Error)->u64{
 let s=e.to_string();if s.contains("recursion limit exceeded"){0x80000003}else if s.contains("number out of range"){0x80000004}else{0x80000001}
}
#[no_mangle]
pub unsafe extern "C" fn oracle_json_forest(sp:*const u8,len:u64,np:*mut u8,ncap:u64,pp:*mut u8,pcap:u64,mp:*mut u8,mcap:u64,writing:u32)->u64{
 if len as usize>MAX||(len>0&&sp.is_null()){return LIMIT}
 let source=if len==0{&[]}else{std::slice::from_raw_parts(sp,len as usize)};
 let value=match serde_json::from_slice::<Value>(source){Ok(v)=>v,Err(e)=>return error(e)};
 let count=tokens(source);if count>MAX/32{return LIMIT}
 if mcap<16||mp.is_null(){return SMALL}
 let(mut rows,mut pool)=(Vec::new(),Vec::new());flatten(&value,u32::MAX,None,&mut rows,&mut pool);
 let nbytes=rows.len()*48;
 if nbytes>MAX||pool.len()>MAX{return LIMIT}
 if writing!=0&&(ncap<nbytes as u64||pcap<pool.len() as u64||(nbytes>0&&np.is_null())||(!pool.is_empty()&&pp.is_null())){return SMALL}
 if writing!=0{
  for (i,row) in rows.iter().enumerate(){std::ptr::copy_nonoverlapping(row.as_ptr(),np.add(i*48),48);}
  if !pool.is_empty(){std::ptr::copy_nonoverlapping(pool.as_ptr(),pp,pool.len());}
 }
 for (i,n) in [rows.len(),nbytes,pool.len(),count].iter().enumerate(){std::ptr::copy_nonoverlapping((*n as u32).to_le_bytes().as_ptr(),mp.add(i*4),4);}
 0
}
#[no_mangle]
pub unsafe extern "C" fn oracle_json_normalize(sp:*const u8,len:u64,out:*mut u8,capacity:u64)->u64{
 if len as usize>MAX||(len>0&&sp.is_null()){return u64::MAX}
 let source=if len==0{&[]}else{std::slice::from_raw_parts(sp,len as usize)};
 let value=match serde_json::from_slice::<Value>(source){Ok(v)=>v,Err(_)=>return u64::MAX};
 let result=serde_json::to_vec(&value).unwrap();
 if !out.is_null()&&capacity>=result.len() as u64{std::ptr::copy_nonoverlapping(result.as_ptr(),out,result.len());}
 result.len() as u64
}
