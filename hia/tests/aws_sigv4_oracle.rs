//! Test-only stdin bridge to the unchanged original auth module.
use std::io::{self, BufRead};
#[derive(Debug)]
pub enum AwsError { Invalid(&'static str) }
#[path="original_auth.rs"]
mod original;
fn unhex(s:&str)->Vec<u8> {
    assert!(s.len()%2==0);
    s.as_bytes().chunks_exact(2).map(|x| {
        let d=|v:u8| match v {b'0'..=b'9'=>v-b'0',b'a'..=b'f'=>v-b'a'+10,_=>panic!("invalid bridge hex")};
        (d(x[0])<<4)|d(x[1])
    }).collect()
}
fn hex(s:&[u8])->String {s.iter().map(|b|format!("{b:02x}")).collect()}
fn text(s:&str)->String {String::from_utf8(unhex(s)).expect("fixture text is UTF-8")}
fn run(line:&str)->String {
    let p:Vec<&str>=line.split('\t').collect(); assert_eq!(p.len(),10);
    let access=text(p[0]); let secret=text(p[1]);let token=if p[3]=="1"{Some(text(p[2]))}else{None};
    let credentials=match original::AwsCredentials::new(access,secret,token) {
        Ok(v)=>v,Err(_)=>return "ERR\tcredentials".into()
    };
    let region=text(p[4]); let service=text(p[5]);let time=text(p[6]);let urltext=text(p[7]);let uri=text(p[8]);let body=unhex(p[9]);
    let url=match url::Url::parse(&urltext) {Ok(v)=>v,Err(_)=>return "ERR\turl".into()};
    match original::signed_post_headers(&url,&region,&credentials,&body,&time,&service,&uri) {
        Ok(headers)=>{
            let sorted:std::collections::BTreeMap<_,_>=headers.iter().map(|(n,v)|(n.as_str(),v)).collect();
            let mut result=format!("OK\t{}",hex(original::host(&url).as_bytes()));
            for (n,v) in sorted {result.push_str(&format!("\t{n}:{}:{}",hex(v.as_bytes()),u8::from(v.is_sensitive())));}
            result
        }
        Err(_)=>"ERR\tsigning".into()
    }
}
fn main() {
    for line in io::stdin().lock().lines() {println!("{}",run(&line.expect("stdin")));}
}
