//! Test-only bridge to the entire unchanged original Bedrock crate.
use pipecat_aws_bedrock::{adapter, AwsCredentials, BedrockClient, BedrockConfig, CompletionRequest};
use pipecat_services::RetryPolicy;
use serde_json::{json, Value};
use std::{io::{self, BufRead}, time::Duration};
mod route_probe;
fn hx(b: &[u8]) -> String { b.iter().map(|x|format!("{x:02x}")).collect() }
fn s<'a>(v: &'a Value,k: &str) -> &'a str { v[k].as_str().unwrap() }
fn parse_fields(raw: &str) -> Value {
    match url::Url::parse(raw) {
        Err(_) => json!({"parsed":false}),
        Ok(u) => {
            let flags=u32::from(!u.username().is_empty())
                | (u32::from(u.password().is_some())<<1)
                | (u32::from(u.query().is_some())<<2)
                | (u32::from(u.fragment().is_some())<<3)
                | (u32::from(u.host_str().is_some())<<4);
            json!({"parsed":true,"scheme_hex":hx(u.scheme().as_bytes()),
                "host_hex":hx(u.host_str().unwrap_or_default().as_bytes()),
                "path_hex":hx(u.path().as_bytes()),"origin_hex":hx(u.as_str().as_bytes()),
                "flags":flags,"port":u.port().unwrap_or(0),"port_present":u.port().is_some(),
                "formatted_host_hex":hx(pipecat_aws_common::auth::host(&u).as_bytes())})
        }
    }
}
fn error_code(stage:&str, text:&str)->u32 {
    if stage=="credentials" { return 0x80000010; }
    if text.contains("AWS region") {return 0x80000011;}
    if text.contains("Bedrock limits") {return 0x80000012;}
    if text.contains("Bedrock endpoint") {return 0x80000013;}
    if text.contains("Bedrock request exceeds limit") {return 0x80000014;}
    if text.contains("Bedrock model") {return 0x80000015;}
    if text.contains("Bedrock signing input") {return 0x80000016;}
    0x80000001
}
fn fail(mut output:Value,stage:&str,error:impl ToString)->Value {
    let text=error.to_string();
    output["ok"]=json!(false);output["stage"]=json!(stage);
    output["code"]=json!(error_code(stage,&text));output["error"]=json!(text);output
}
fn run(c:&Value)->Value {
    if c["kind"]=="route" {
        let model=s(c,"model");let stream=c["streaming"].as_bool().unwrap();
        let request:CompletionRequest=serde_json::from_value(json!({"model":model,"context":{"messages":[{"role":"user","content":"route"}]}})).unwrap();
        let settings=pipecat_aws_bedrock::settings::BedrockSettings::resolve(&request);
        let origin=url::Url::parse(s(c,"origin")).unwrap();
        let result=route_probe::probe(origin,model,stream);
        return match result {
            Ok((url,canonical))=>json!({"model_valid":settings.is_ok(),"route_ok":true,"url_hex":hx(url.as_str().as_bytes()),
                "path_hex":hx(url.path().as_bytes()),"canonical_hex":hx(canonical.as_bytes())}),
            Err(e)=>json!({"model_valid":settings.is_ok(),"route_ok":false,"error":e.to_string()})
        };
    }
    let raw=s(c,"endpoint");let stream=c["streaming"].as_bool().unwrap();
    let request:CompletionRequest=serde_json::from_value(c["request"].clone()).unwrap();
    let mut output=json!({"parsed":parse_fields(raw)});
    // Record the original adapter's prepared model/body as this component's
    // explicit input boundary; the public client is still executed separately.
    match adapter::prepare(&request,stream) {
        Ok(p)=>{output["prepared"]=json!({"ok":true,"model":p.model,"body_hex":hx(&serde_json::to_vec(&p.body).unwrap())});},
        Err(e)=>{output["prepared"]=json!({"ok":false,"error":e.to_string()});}
    }
    let token=c["token"].as_str().map(str::to_owned);
    let credentials=match AwsCredentials::new(s(c,"access"),s(c,"secret"),token) {
        Ok(x)=>x,Err(e)=>return fail(output,"credentials",e)
    };
    let mut config=BedrockConfig::new(credentials,s(c,"region"));
    config.endpoint=raw.into();
    let limits=c["limits"].as_array().unwrap();
    config.limits.max_request_bytes=limits[0].as_u64().unwrap() as usize;
    config.limits.max_event_bytes=limits[1].as_u64().unwrap() as usize;
    config.limits.max_response_bytes=limits[2].as_u64().unwrap() as usize;
    config.limits.max_output_bytes=limits[3].as_u64().unwrap() as usize;
    config.limits.queue_capacity=limits[4].as_u64().unwrap() as usize;
    let flags=c["timeout_flags"].as_u64().unwrap();
    config.limits.connect_timeout=Duration::from_secs(u64::from(flags&1!=0));
    config.limits.idle_timeout=Duration::from_secs(u64::from(flags&2!=0));
    config.limits.request_timeout=Duration::from_secs(u64::from(flags&4!=0));
    config.retry=if c["retry"].as_u64().unwrap()==0 {RetryPolicy::Never}
        else {RetryPolicy::OnceOnHeaderTimeout{timeout:Duration::from_secs(u64::from(flags&8!=0))}};
    let client=match BedrockClient::new(config) {Ok(x)=>x,Err(e)=>return fail(output,"config",e)};
    if let Ok(p)=client.prepare(&request,stream) {
        let (u,canonical)=route_probe::probe(url::Url::parse(raw).unwrap(),&p.model,stream).unwrap();
        output["route"]=json!({"url_hex":hx(u.as_str().as_bytes()),"path_hex":hx(u.path().as_bytes()),"canonical_hex":hx(canonical.as_bytes())});
    }
    match client.signed_request(&request,stream,s(c,"time")) {
        Err(e)=>fail(output,"request",e),
        Ok(request)=>{
            let mut headers:Vec<_>=request.headers().iter().map(|(n,v)|json!({"name":n.as_str(),"value_hex":hx(v.as_bytes()),"sensitive":v.is_sensitive()})).collect();
            headers.sort_by(|a,b|s(a,"name").cmp(s(b,"name")));
            output["ok"]=json!(true);output["code"]=json!(0);
            output["method"]=json!(request.method().as_str());
            output["url_hex"]=json!(hx(request.url().as_str().as_bytes()));
            output["headers"]=json!(headers);
            output["body_hex"]=json!(hx(request.body().and_then(|b|b.as_bytes()).unwrap()));
            output
        }
    }
}
fn main() {
    for line in io::stdin().lock().lines() {
        let line=line.unwrap();let c:Value=serde_json::from_str(&line).unwrap();
        println!("{}",run(&c));
    }
}
