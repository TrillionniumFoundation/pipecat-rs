//! Full-original endpoint oracle plus Rust IpAddr loopback observations.
use std::io::{self,BufRead};
#[derive(Debug)]
pub enum AwsError { Invalid(&'static str) }
#[path="original_auth.rs"] mod original;
mod regional;
fn unhex(s:&str)->Vec<u8>{
 assert!(s.len()%2==0);
 s.as_bytes().chunks_exact(2).map(|x|{
  let d=|v:u8|match v{b'0'..=b'9'=>v-b'0',b'a'..=b'f'=>v-b'a'+10,_=>panic!("hex")};
  (d(x[0])<<4)|d(x[1])
 }).collect()
}
fn hex(s:&str)->String{s.as_bytes().iter().map(|b|format!("{b:02x}")).collect()}
fn text(s:&str)->String{String::from_utf8(unhex(s)).expect("UTF-8 fixture")}
fn code(result:Result<url::Url,AwsError>)->u32{
 match result{
  Ok(_)=>0,
  Err(AwsError::Invalid("AWS endpoint route"))=>0x80000003,
  Err(AwsError::Invalid("endpoint must be the regional AWS route or literal loopback"))=>0x80000004,
  Err(_)=>0x80000001
 }
}
fn route(provider:u32)->(&'static str,bool){
 match provider{1=>("/v1/speech",false),2=>("/stream-transcription-websocket",true),3=>("/",false),_=>panic!("provider")}
}
fn admission(value:&str,expected:&str,path:&str,ws:bool,region_valid:bool)->String{
 let status=if region_valid {code(original::endpoint(value,expected,path,ws))}else{0x80000001};
 let (parsed,scheme,host,parsed_path,flags,port,pp,formatted,serialized)=match url::Url::parse(value){
  Ok(u)=>{
   let flags=u32::from(!u.username().is_empty())|u32::from(u.password().is_some())<<1
    |u32::from(u.query().is_some())<<2|u32::from(u.fragment().is_some())<<3|u32::from(u.host_str().is_some())<<4;
   (1,u.scheme().to_owned(),u.host_str().unwrap_or_default().to_owned(),u.path().to_owned(),
    flags,u.port().unwrap_or(0),u8::from(u.port().is_some()),original::host(&u),u.to_string())
  }
  Err(_)=>(0,String::new(),String::new(),String::new(),0,0,0,String::new(),String::new())
 };
 format!("A\t{status}\t{parsed}\t{}\t{}\t{}\t{flags}\t{port}\t{pp}\t{}\t{}\t{}\t{}\t{}",
  hex(&scheme),hex(&host),hex(&parsed_path),hex(&formatted),hex(&serialized),hex(expected),hex(path),u8::from(ws))
}
fn run(line:&str)->String{
 let p:Vec<_>=line.split('\t').collect();
 match p[0] {
  "I"=>{let value=text(p[1]);let result=value.trim_matches(['[',']']).parse::<std::net::IpAddr>().is_ok_and(|ip|ip.is_loopback());
        format!("I\t{}",u8::from(result))}
  "R"=>{let provider:u32=p[1].parse().unwrap();let region=text(p[2]);let valid=original::region(&region).is_ok();
        let (path,ws)=route(provider);format!("R\t{}\t{}\t{}\t{}",if valid{0}else{0x80000001u32},
          hex(&regional::endpoint(&region,provider)),hex(path),u8::from(ws))}
  "E"=>admission(&text(p[1]),&text(p[2]),&text(p[3]),p[4]=="1",true),
  "P"=>{let provider:u32=p[1].parse().unwrap();let region=text(p[2]);let value=text(p[3]);
        let (path,ws)=route(provider);admission(&value,&regional::endpoint(&region,provider),path,ws,original::region(&region).is_ok())}
  _=>panic!("mode")
 }
}
fn main(){for line in io::stdin().lock().lines(){println!("{}",run(&line.expect("stdin")));}}
