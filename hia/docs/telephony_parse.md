# Borrowed telephony event parsing

`protocol/telephony_parse.hia` ports the synchronous admission and typed event
rules of `TelephonyCodec::parse` in
`rust/crates/pipecat-protocol/src/telephony.rs`. The direct HIA module accepts
Twilio, Plivo, Telnyx, Vonage and Exotel configurations. It executes every
recognized event branch and the original unknown-event branch. Network I/O,
owned Rust `Value`/string/vector allocation and session sequencing are separate
contracts.

The parser validates complete default-serde JSON before interpreting fields.
Decoded duplicate object keys select the last value. A present optional string,
number, array or object must have the required type; explicit JSON null is not
equivalent to an absent field. Unknown fields still undergo whole-Value JSON
admission, including the default recursion and finite-number rules.

## Configuration and wire admission

The provider IDs are Twilio 0, Plivo 1, Telnyx 2, Vonage 3 and Exotel 4.
Encoding IDs are PCMU 0, PCMA 1 and PCM16 little endian 2. Twilio and Plivo use
8000 Hz PCMU. Telnyx uses 8000 Hz with configured PCMU or PCMA. Vonage and
Exotel require a positive configured rate and PCM16 little endian. The stream
identifier must be nonempty valid UTF-8 except for Vonage, whose constructor
has no configured stream identifier and ignores that argument.

The caller supplies an explicit wire-byte limit, including zero if intended.
Size checking precedes wire parsing. Text and non-Vonage binary messages are
JSON. Vonage binary messages are raw mono PCM16: empty data is valid and odd
byte lengths are rejected. Public JSON cannot change the selected provider,
configured encoding or sample rate.

| Provider | Stream field | Sequence field | Recognized events |
|---|---|---|---|
| Twilio | streamSid | sequenceNumber | connected, start, media, dtmf, mark, stop, error |
| Plivo | streamId | sequenceNumber | connected, start, media, dtmf, playedStream, clearedAudio, stop, error |
| Telnyx | stream_id | sequence_number | connected, start, media, dtmf, mark, stop, error |
| Vonage | stream_id | sequenceNumber | websocket:connected, websocket:dtmf, websocket:cleared, websocket:notify |
| Exotel | stream_sid | sequenceNumber | connected, start, media, dtmf, stop, error |

Optional numeric fields accept a stored unsigned integer or a nonempty string
of ASCII digits that fits u64. Leading zeros in strings are accepted; signs,
whitespace, fractions and exponent strings are refused. JSON floating numbers
such as `1.0`, `1e0` and `-0` are not stored unsigned integers. A present
sequence must be positive. Chunk, timestamp and duration may be zero.

## Typed behavior

Start requires an object and a stream identifier at the root, nested start
object, or both. Two supplied identifiers must decode to exactly the same
string before any format check. Provider-specific call/account/format/rate keys
match the source. Format defaults to the configured encoding/rate and one
channel. Wire encoding names admit only PCMU/PCMA aliases; L16 and PCM16 names
remain unsupported as in the source. Negotiated rate/encoding must match the
configuration. Tracks default to an empty string vector; customParameters
defaults to an empty object. Both retain explicit-null and wrong-type errors.

Media requires a nonempty string containing canonical standard Base64.
Base64 and PCM alignment checks precede track/chunk/timestamp checks. The output
describes the validated source token and decoded byte count; callers can use the
separately qualified JSON-string and Base64 modules to materialize the bytes.

DTMF admits the twelve keys 0–9, * and #. Vonage additionally accepts stored
unsigned JSON numbers 0–9, can take the digit from the root, and falls back to
the nested object only when the root digit field is absent. A root null digit
does not fall back. If a dtmf field exists it must be an object, even when a
valid root digit is present.

Mark and Plivo playedStream preserve their different nesting. Stop metadata
defaults to an empty object only when absent. Notify and Error payloads may be
any admitted JSON Value and default to null. Unknown events retain the entire
message and their event string, and return before configured stream mismatch
checking. Root stream and sequence types are still checked before this early
return. Every recognized event performs the final configured stream check after
its own typed validation.

## Borrowed ABI and atomic result

```text
pc_telephony_parse(provider: u32, configured_id: readbuf,
                   rate: u32, receive_encoding: u32, limit: u64,
                   wire: readbuf, binary: u32,
                   work: mutbuf, fields: mutbuf, output: mutbuf) -> u32
```

The foreign wrapper returns u64: high 32 bits borrowed-ABI status, low 32 bits
the parser result. All ranges are at most 1 MiB and must be live throughout the
call. Mutable ranges must be disjoint from all other ranges; readonly inputs
may alias each other. Numeric pointer guards do not prove allocation provenance.

`fields` requires 256 bytes and is private scratch. For JSON, `work` requires
at least `max(wire length, 32)` bytes; Vonage binary permits zero work bytes.
Only the first 256 fields bytes are modified. Both scratch buffers may change
on a typed refusal. `output` requires 256 bytes on success, receives one complete
record after all input validation, and is unchanged on every refusal. Output
and fields tails remain unchanged. The output allocation check follows input
validation. The extra metadata scratch keeps each direct HIA function within the
pinned compiler's 64 KiB stack-frame limit; the compiler limit is unchanged.

| Low result | Meaning |
|---|---|
| 0 | Complete borrowed event admitted |
| 0x80000001 | Invalid provider/configuration or binary flag |
| 0x80000002 | Wire byte limit exceeded |
| 0x80000003 | Insufficient work or fields scratch |
| 0x80000004 | Missing/wrong typed field, numeric admission, sequence or DTMF refusal |
| 0x80000005 | Unsupported or mismatched encoding |
| 0x80000006 | Negotiated sample rate mismatch |
| 0x80000007 | Stream identifier mismatch |
| 0x80000008 | JSON/UTF-8 admission, invalid configured identifier UTF-8, or tracks deserialization |
| 0x80000009 | Base64 refusal |
| 0x8000000a | PCM16 byte alignment refusal |
| 0x8000000b | Insufficient final output capacity |

These are stable category mappings, not Rust error strings. The original error
ordering is preserved within the admitted resource profile. The separate ABI
statuses 1–4 denote excessive extent, null nonempty range, pointer overflow and
mutable overlap; check them before interpreting the low result.

### Output record

The record contains 32 little-endian u64 words. A source span is
`(exclusive_stop << 32) | start`. Zero denotes absence or a documented default.
Quoted empty strings have nonzero spans. Source storage must remain live and
immutable while a borrowed event is used.

| Word | Meaning |
|---:|---|
| 0 | Provider |
| 1 | Kind: Connected 0, Start 1, Media 2, Dtmf 3, Mark 4, Stop 5, Cleared 6, Notify 7, Error 8, Unknown 9 |
| 2 | Presence flags: stream 1, sequence 2, binary input 4 |
| 3 | Sequence, or zero when absent |
| 4–6 | Configured encoding, sample rate, channels 1 |
| 7 | Decoded Media byte length |
| 8–10 | Event string span, complete root Value span, selected stream string span |
| 11–12 | Start/Stop metadata object span, track string span |
| 13 | Numeric presence: chunk 1, timestamp 2, duration 4 |
| 14–16 | Chunk, timestamp milliseconds, duration milliseconds |
| 17 | DTMF code: digits 0–9 map to 1–10, * to 11, # to 12 |
| 18 | Media Base64 string, Notify/Error Value, or raw Vonage binary span |
| 19–22 | Tracks, customParameters, call ID, account ID spans |
| 23–26 | Protocol, version, content-type, mark name spans |
| 27 | Start format object span |
| 28–31 | Zero |

For raw Vonage binary, event/root spans are zero and the payload span is
`wire_length << 32`. Empty binary therefore has payload span zero but remains
unambiguously a binary Media event. Missing Start tracks/customParameters and
Stop metadata mean their typed empty defaults; missing Notify/Error payload
means null. General JSON values remain source spans. This module does not
materialize serde floating-point values, heap graphs or reference-counted frames.

## Qualification and reproduction

Seven mandatory tests execute the emitted native parser. They include a
source-bound corpus of **5349 actual calls to the unchanged original Rust
parser**, covering all providers/events, incorrect field types, duplicate
decoded keys, defaults, numeric spellings, format checks, Base64 refusals,
Unicode, recursion, binary messages and deterministic mixed inputs.

The fixture stores compressed original results plus all original source hashes,
the exact dependency-lock hash and original library/compiler identities. Every
ordinary test run checks the source identities, corpus digests and native
reconstruction. No Rust toolchain is needed to consume this mandatory corpus.
Tests also exercise a full 1 MiB Vonage binary message, all twelve DTMF keys,
resource boundaries, output atomicity, error precedence and foreign-buffer
guards. Python reconstructs borrowed results only as a test observer.

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_telephony_parse_native.py -v
```

For live comparison, build `hia/tests/telephony_parse_oracle.rs` using the
existing `build_telephony_oracle.build(..., bridge=...)` helper, then set
`PIPECAT_TELEPHONY_PARSE_ORACLE` to its emitted library. The live run made
5488 tracked native calls and 5475 original-parser calls, with all seven tests
passing. The same tests passed without the live oracle. Optional
`PIPECAT_TELEPHONY_PARSE_REPORT` records invocation counts; no test is skipped
when the live oracle is absent.

Session transitions are implemented in [telephony_session.md](telephony_session.md).
The [atomic receive owner](telephony_receive.md) composes parsing and session
mutation with frozen configuration and transactional output. Outgoing
[control](telephony_control.md) and [audio](telephony_audio.md) codecs are
separate native modules. Complete transport loops, owned typed events and
provider/device integration still require their own executed acceptance.

