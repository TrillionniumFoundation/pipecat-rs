//! Test-only real HTTP transport to the complete unchanged Bedrock client.
//!
//! The response bytes and write partitions are test inputs. The original
//! BedrockClient::converse owns collection, limits, JSON and text selection.
use base64::{engine::general_purpose::STANDARD, Engine};
use pipecat_aws_bedrock::{AwsCredentials, BedrockClient, BedrockConfig, CompletionRequest,
                         Context, Message, Role};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex, atomic::{AtomicUsize, Ordering}};
use std::time::Duration;
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::{TcpListener, TcpStream}};

const LIMIT: usize = 64 * 1024 * 1024;

struct Input {
    body: Vec<u8>,
    max_response: usize,
    max_output: usize,
    framing: String,
    split: usize,
    status: u16,
    content_type: Option<String>,
    declared_length: Option<u64>,
}

fn integer(value: &Value, name: &str) -> Result<u64, String> {
    value.get(name).and_then(Value::as_u64).ok_or_else(|| format!("{name} must be u64"))
}

fn input(value: &Value) -> Result<Input, String> {
    let encoded = value.get("body").and_then(Value::as_str).ok_or("body must be base64 text")?;
    let body = STANDARD.decode(encoded).map_err(|_| "invalid body transport base64")?;
    if body.len() > 2 * 1024 * 1024 { return Err("test response exceeds transport bound".into()); }
    let framing = value.get("framing").and_then(Value::as_str).ok_or("missing framing")?;
    if !["length", "chunked", "eof", "truncated"].contains(&framing) {
        return Err("unknown test framing".into());
    }
    let status = integer(value, "status")?;
    if !(100..=999).contains(&status) { return Err("invalid test HTTP status".into()); }
    let content_type = match value.get("content_type") {
        Some(Value::Null) => None,
        Some(Value::String(value)) if !value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) => Some(value.clone()),
        _ => return Err("invalid test content type".into()),
    };
    let declared_length = value.get("declared_length").map(|_| integer(value, "declared_length")).transpose()?;
    Ok(Input {body, max_response: integer(value, "max_response")? as usize,
              max_output: integer(value, "max_output")? as usize,
              framing: framing.into(), split: integer(value, "split")? as usize,
              status: status as u16, content_type, declared_length})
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
    let mut header = format!("HTTP/1.1 {} Test\r\nConnection: close\r\n", input.status);
    if let Some(value) = &input.content_type { header.push_str(&format!("Content-Type: {value}\r\n")); }
    if input.framing == "chunked" {
        header.push_str("Transfer-Encoding: chunked\r\n");
    } else if input.framing == "length" || input.framing == "truncated" {
        let count = input.declared_length.unwrap_or(input.body.len() as u64 + u64::from(input.framing == "truncated"));
        header.push_str(&format!("Content-Length: {count}\r\n"));
    }
    header.push_str("\r\n"); stream.write_all(header.as_bytes()).await?;
    let split = if input.split == 0 { input.body.len().max(1) } else { input.split };
    for chunk in input.body.chunks(split) {
        if input.framing == "chunked" {
            stream.write_all(format!("{:x}\r\n", chunk.len()).as_bytes()).await?;
        }
        stream.write_all(chunk).await?;
        if input.framing == "chunked" { stream.write_all(b"\r\n").await?; }
    }
    if input.framing == "chunked" { stream.write_all(b"0\r\n\r\n").await?; }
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
pub unsafe extern "C" fn oracle_bedrock_response(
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
