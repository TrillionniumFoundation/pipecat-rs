//! Test-only bridge; the decoder body is included unchanged from the Rust source.
use std::io::{self, Read};
#[derive(Debug)]
pub enum ServiceError { Protocol(String) }
#[path = "../../rust/crates/pipecat-services/src/sse.rs"]
mod original;
fn unhex(s: &str) -> Vec<u8> {
    if s == "-" { return vec![]; }
    assert!(s.len() % 2 == 0);
    (0..s.len()).step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap()).collect()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|x| format!("{x:02x}")).collect()
}
fn main() {
    let mut input = String::new();
    io::stdin().read_to_string(&mut input).unwrap();
    for line in input.lines() {
        let mut words = line.split_whitespace();
        let max: usize = words.next().unwrap().parse().unwrap();
        let mut decoder = original::SseDecoder::new(max);
        let mut rows = Vec::new();
        for word in words {
            let (events, error) = match decoder.feed(&unhex(word)) {
                Ok(events) => (events, None),
                Err(ServiceError::Protocol(message)) => {
                    let kind = if message.contains("size limit") { "limit" }
                        else if message.contains("UTF-8") { "utf8" }
                        else { panic!("unexpected original error: {message}") };
                    (vec![], Some(kind))
                }
            };
            let serialized = events.iter().map(|e| {
                let event = e.event.as_ref().map(|v| format!("\"{}\"", hex(v.as_bytes())))
                    .unwrap_or("null".into());
                format!("{{\"event_hex\":{},\"data_hex\":\"{}\"}}", event, hex(e.data.as_bytes()))
            }).collect::<Vec<_>>().join(",");
            let err = error.map(|e| format!("\"{e}\"")).unwrap_or("null".into());
            rows.push(format!("{{\"events\":[{}],\"error\":{},\"pending\":{}}}",
                serialized, err, decoder.has_pending_data()));
            if error.is_some() { break; }
        }
        println!("{{\"feeds\":[{}]}}", rows.join(","));
    }
}
