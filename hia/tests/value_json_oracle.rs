//! Test transport: construct original serde_json::Value variants and call to_vec.
use serde_json::{Map, Number, Value};
fn get(nodes:&[u8], i:usize, at:usize, len:usize)->Option<u64>{
 let s=nodes.get(i.checked_mul(48)?.checked_add(at)?..i*48+at+len)?;
 let mut n=0u64;for (j,b) in s.iter().enumerate(){n|=(*b as u64)<<(8*j)}Some(n)
}
fn text(pool:&[u8],at:u64,len:u64)->Option<String>{
 let end=at.checked_add(len)?;Some(std::str::from_utf8(pool.get(at as usize..end as usize)?).ok()?.to_owned())
}
fn value(nodes:&[u8],pool:&[u8],root:usize)->Option<Value>{
 if nodes.len()%48!=0||root>=nodes.len()/48{return None}
 let end=get(nodes,root,8,4)? as usize;if end<=root||end>nodes.len()/48{return None}
 let mut slots:Vec<Option<Value>>=(root..end).map(|_|None).collect();
 for i in (root..end).rev(){
  let bits=get(nodes,i,32,8)?;
  let v=match get(nodes,i,0,4)? {
   0=>Value::Null,1=>Value::Bool(bits!=0),
   2=>Value::Number(Number::from(bits)),
   3=>Value::Number(Number::from(bits as i64)),
   4=>Value::Number(Number::from_f64(f64::from_bits(bits))?),
   5=>Value::String(text(pool,get(nodes,i,16,4)?,get(nodes,i,20,4)?)?),
   6|7=>{
    let stop=get(nodes,i,8,4)? as usize;let object=get(nodes,i,0,4)?==7;
    let mut array=Vec::new();let mut map=Map::new();let mut child=i+1;
    while child<stop {
     let v=slots.get_mut(child-root)?.take()?;
     if object {map.insert(text(pool,get(nodes,child,24,4)?,get(nodes,child,28,4)?)?,v);} else {array.push(v);}
     let next=get(nodes,child,8,4)? as usize;if next<=child||next>stop{return None}child=next;
    }
    if object{Value::Object(map)}else{Value::Array(array)}
   },_=>return None
  };slots[i-root]=Some(v);
 }slots[0].take()
}
#[no_mangle]
pub unsafe extern "C" fn oracle_value_json(np:*const u8,n:u64,sp:*const u8,s:u64,index:u32,op:*mut u8,capacity:u64)->u64 {
 if n>1048576||s>1048576||(n>0&&np.is_null())||(s>0&&sp.is_null()){return u64::MAX}
 let nodes=if n==0{&[]}else{std::slice::from_raw_parts(np,n as usize)};
 let pool=if s==0{&[]}else{std::slice::from_raw_parts(sp,s as usize)};
 let Some(v)=value(nodes,pool,index as usize) else{return u64::MAX};
 let Ok(data)=serde_json::to_vec(&v) else{return u64::MAX};
 if data.len() as u64<=capacity&&!op.is_null(){std::ptr::copy_nonoverlapping(data.as_ptr(),op,data.len());}
 data.len() as u64
}
