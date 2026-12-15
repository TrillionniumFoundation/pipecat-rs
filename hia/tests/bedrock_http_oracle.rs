//! Test-only raw HTTP/1 wire responder for the unchanged complete Bedrock client.
//!
//! This bridge never parses, repairs, or classifies response bytes. The original
//! reqwest/hyper stack owns status, headers, framing, EOF and client policy.
use base64::{engine::general_purpose::STANDARD, Engine};
use pipecat_aws_bedrock::{AwsCredentials, BedrockClient, BedrockConfig, CompletionRequest,
                         Context, Message, Role};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}};
use std::time::Duration;
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}};

const LIMIT: usize = 64 * 1024 * 1024;

struct Input {
    wire: Vec<u8>,
    max_response: usize,
    max_output: usize,
    split: usize,
}

fn integer(value: &Value, name: &str) -> Result<u64, String> {
    value.get(name).and_then(Value::as_u64).ok_or_else(|| format!("{name} must be u64"))
}

fn input(value: &Value) -> Result<Input, String> {
    let encoded = value.get("wire").and_then(Value::as_str).ok_or("wire must be base64 text")?;
    let wire = STANDARD.decode(encoded).map_err(|_| "invalid raw HTTP transport base64")?;
    if wire.len() > 2 * 1024 * 1024 { return Err("test raw HTTP response exceeds transport bound".into()); }
    if value.get("eof") != Some(&Value::Bool(true)) { return Err("test responder requires explicit EOF".into()); }
    Ok(Input {wire, max_response: integer(value, "max_response")? as usize,
              max_output: integer(value, "max_output")? as usize,
              split: integer(value, "split")? as usize})
}

async fn read_request(stream: &mut TcpStream) -> Result<Value, String> {
    let mut all = Vec::new();
    let end = loop {
        if let Some(index) = all.windows(4).position(|w| w == b"\r\n\r\n") { break index + 4; }
        if all.len() >= 64 * 1024 { return Err("test request header limit".into()); }
        let mut chunk = [0u8; 4096];
        let count = stream.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if count == 0 { return Err("test request ended before headers".into()); }
        all.extend_from_slice(&chunk[..count]);
    };
    let header = std::str::from_utf8(&all[..end]).map_err(|e| e.to_string())?;
    let mut lines = header.split("\r\n");
    let route = lines.next().ok_or("missing test request route")?.to_owned();
    let mut length = None;
    let mut signed = false;
    let mut token = false;
    for line in lines {
        if let Some((key, value)) = line.split_once(':') {
            let value = value.trim();
            if key.eq_ignore_ascii_case("content-length") {
                length = Some(value.parse::<usize>().map_err(|e| e.to_string())?);
            }
            if key.eq_ignore_ascii_case("authorization") {
                signed = value.starts_with("AWS4-HMAC-SHA256 ")
                    && value.contains("/us-east-1/bedrock/aws4_request");
            }
            if key.eq_ignore_ascii_case("x-amz-security-token") { token = value == "FAKETOKEN/+=="; }
        }
    }
    let length = length.ok_or("original request did not provide content-length")?;
    if length > 1024 * 1024 { return Err("test request body limit".into()); }
    let mut body = all[end..].to_vec();
    while body.len() < length {
        let mut chunk = [0u8; 4096];
        let count = stream.read(&mut chunk).await.map_err(|e| e.to_string())?;
        if count == 0 { return Err("original request body truncated".into()); }
        body.extend_from_slice(&chunk[..count]);
    }
    body.truncate(length);
    let body = String::from_utf8(body).map_err(|e| e.to_string())?;
    Ok(json!({"route":route,"body":body,"signed":signed && token}))
}

async fn send_response(stream: &mut TcpStream, input: &Input) -> std::io::Result<()> {
    let split = if input.split == 0 { input.wire.len().max(1) } else { input.split };
    for chunk in input.wire.chunks(split) {
        stream.write_all(chunk).await?;
        // Write partitions are stimuli, not assumptions about received TCP reads.
        // Yielding lets the real client exercise a partially delivered wire.
        if input.split != 0 { tokio::task::yield_now().await; }
    }
    stream.shutdown().await
}

async fn observe(value: &Value) -> Result<Value, String> {
    let input = input(value)?;
    let listener = TcpListener::bind("127.0.0.1:0").await.map_err(|e| e.to_string())?;
    let address = listener.local_addr().map_err(|e| e.to_string())?;
    if !address.ip().is_loopback() { return Err("test listener is not loopback".into()); }
    let credentials = AwsCredentials::new("BEDROCKEXAMPLE", "FAKESECRET", Some("FAKETOKEN/+==".into()))
        .map_err(|e| e.to_string())?;
    let mut config = BedrockConfig::new(credentials, "us-east-1");
    config.endpoint = format!("http://{address}/");
    config.limits.max_response_bytes = input.max_response;
    config.limits.connect_timeout = Duration::from_secs(5);
    config.limits.idle_timeout = Duration::from_secs(5);
    config.limits.request_timeout = Duration::from_secs(10);
    let client = BedrockClient::new(config).map_err(|e| format!("test configuration: {e}"))?;
    let max_output = input.max_output;
    let seen = Arc::new(AtomicUsize::new(0));
    let captured = Arc::new(Mutex::new(None::<Value>));
    let server_seen = seen.clone();
    let server_captured = captured.clone();
    let server = tokio::spawn(async move {
        if let Ok((mut stream, peer)) = listener.accept().await {
            if !peer.ip().is_loopback() { return; }
            server_seen.fetch_add(1, Ordering::SeqCst);
            match read_request(&mut stream).await {
                Ok(request) => *server_captured.lock().unwrap() = Some(request),
                Err(error) => { *server_captured.lock().unwrap() = Some(json!({"test_error":error})); return; }
            }
            // An early original HTTP/limit error may close its socket while
            // the test responder writes. No alternative policy runs here.
            let _ = send_response(&mut stream, &input).await;
        }
    });
    let request = CompletionRequest::new("us.amazon.nova-lite-v1:0",
        Context::new(vec![Message::text(Role::User, "Hello")]));
    let result = client.converse(request, max_output).await;
    server.abort(); let _ = server.await;
    let request = captured.lock().unwrap().clone();
    let count = seen.load(Ordering::SeqCst);
    if count > 1 || (count == 1 && request.is_none()) {
        return Err("original HTTP request was not captured completely".into());
    }
    let outcome = match result {
        Ok(text) => json!({"ok":true,"text":text}),
        Err(error) => json!({"ok":false,"error":error.to_string()}),
    };
    Ok(json!({"outcome":outcome,"http_requests":count,"request":request}))
}

#[no_mangle]
pub unsafe extern "C" fn oracle_bedrock_http(
    source: *const u8, length: u64, output: *mut u8, capacity: u64,
) -> u64 {
    if length > LIMIT as u64 || (length != 0 && source.is_null()) { return u64::MAX; }
    let raw = if length == 0 { &[] } else { std::slice::from_raw_parts(source, length as usize) };
    let value = match serde_json::from_slice::<Value>(raw) {
        Ok(value) => match tokio::runtime::Builder::new_current_thread().enable_all().build() {
            Ok(runtime) => match runtime.block_on(observe(&value)) {
                Ok(value) => value,
                Err(error) => json!({"input_error":error}),
            },
            Err(error) => json!({"input_error":error.to_string()}),
        },
        Err(error) => json!({"input_error":error.to_string()}),
    };
    let bytes = serde_json::to_vec(&value).unwrap();
    if bytes.len() > LIMIT { return u64::MAX; }
    if !output.is_null() {
        if capacity < bytes.len() as u64 { return u64::MAX - 1; }
        std::ptr::copy_nonoverlapping(bytes.as_ptr(), output, bytes.len());
    }
    bytes.len() as u64
}
