//! Test-only bridge to the full unchanged original AWS presign implementation.
use std::io::{self,BufRead};
#[derive(Debug)]
pub enum AwsError { Invalid(&'static str) }
#[path="original_auth.rs"]
mod original;
fn unhex(s:&str)->Vec<u8> {
 assert!(s.len()%2==0);
 s.as_bytes().chunks_exact(2).map(|x|{
  let d=|v:u8|match v {b'0'..=b'9'=>v-b'0',b'a'..=b'f'=>v-b'a'+10,_=>panic!("bridge hex")};
  (d(x[0])<<4)|d(x[1])
 }).collect()
}
fn hex(s:&[u8])->String{s.iter().map(|b|format!("{b:02x}")).collect()}
fn text(s:&str)->String{String::from_utf8(unhex(s)).expect("fixture UTF-8")}
fn run(line:&str)->String {
 let p:Vec<&str>=line.split('\t').collect();let n:usize=p[7].parse().unwrap();assert_eq!(p.len(),8+2*n);
 let token=if p[3]=="1"{Some(text(p[2]))}else{None};
 let credentials=match original::AwsCredentials::new(text(p[0]),text(p[1]),token){
  Ok(x)=>x,Err(_)=>return "ERR\tcredentials".into()
 };
 let region=text(p[4]);let time=text(p[5]);
 let url=match url::Url::parse(&text(p[6])){Ok(x)=>x,Err(_)=>return "ERR\turl".into()};
 let mut query=std::collections::BTreeMap::new();
 for i in 0..n {query.insert(text(p[8+2*i]),text(p[9+2*i]));}
 match original::presign(&url,&region,&credentials,query,&time){
  Ok(value)=>format!("OK\t{}\t{}\t{}\t{}\t{}",hex(url.as_str().as_bytes()),
   hex(original::host(&url).as_bytes()),hex(url.path().as_bytes()),
   hex(value.as_str().as_bytes()),hex(format!("{value:?}").as_bytes())),
  Err(_)=>"ERR\tsigning".into()
 }
}
fn main(){for line in io::stdin().lock().lines(){println!("{}",run(&line.expect("stdin")));}}
