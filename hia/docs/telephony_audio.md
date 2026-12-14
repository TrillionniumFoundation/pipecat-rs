# Native outgoing telephony audio

`protocol/telephony_audio.hia` implements `TelephonyCodec::encode_audio` and
`encode_pcm16` from [the original codec](../../rust/crates/pipecat-protocol/src/telephony.rs).
It composes native configuration, JSON string, G.711 and Base64 code. All
validation, conversion and wire emission run in HIA machine code, without
intermediate audio allocation or host callbacks.

## API

Every entry begins with provider u32, stream ID readbuf, configured rate u32,
configured send encoding u32, wire limit u64 and audio readbuf. Provider tags
and configuration rules are defined in [telephony_control.md](telephony_control.md).
The original default limit is 1,048,576 bytes. Encoding tags are 0 PCMU,
1 PCMA and 2 PCM16 little-endian.

| Entry | Additional arguments | Success |
| --- | --- | --- |
| `pc_telephony_audio_len` | input encoding u32, input rate u32, channels u32 | Wire byte count |
| `pc_telephony_audio_encode` | Same, then output mutbuf | Written byte count |
| `pc_telephony_pcm16_len` | input rate u32 | Wire byte count |
| `pc_telephony_pcm16_encode` | input rate u32, output mutbuf | Written byte count |

Success zero means the original None result: send no message. A positive result
is a binary message for Vonage and a UTF-8 text message for every other provider.
Encoded input must match configured encoding/rate and have one channel. PCM
input contains complete little-endian i16 samples at the configured rate; it is
converted to G.711 when configured, otherwise retained as PCM16. Resampling is
an upstream operation. Telnyx's send encoding corresponds to the original
constructor's inbound argument.

| Provider | Output |
| --- | --- |
| Twilio | event=media, media.payload=Base64, streamSid |
| Plivo | event=playAudio, media.contentType=audio/x-mulaw, media.payload, media.sampleRate, streamId |
| Telnyx | event=media, media.payload; no outgoing stream ID |
| Vonage | Raw PCM16 binary |
| Exotel | event=media, media.payload, stream_sid |

Text matches compact default serde_json key order and escaping. Base64 uses the
standard alphabet and padding. PCM conversion and Base64 emission compose
directly on each input group, without a temporary converted buffer.

## Validation, errors and ownership

Configuration is checked first. Encoded input checks format/channel, rate,
raw size, emptiness and PCM alignment, in that order. PCM input checks alignment
before rate and applies the raw size limit to converted bytes. Nonempty text
must also fit the limit after Base64, escaping and JSON overhead. These rules
preserve the reference methods' error precedence.

| Low word | Meaning |
| --- | --- |
| 0x80000001 | Invalid configured provider/rate/encoding/stream ID |
| 0x80000002 | Input encoding mismatch or channel count other than one |
| 0x80000003 | Input rate differs from configured rate |
| 0x80000004 | Incomplete PCM16 sample |
| 0x80000005 | Raw or serialized message exceeds configured limit |
| 0x80000006 | Insufficient output capacity |
| 0x80000008 | Malformed consumed stream-ID UTF-8 |

The shared borrowed ABI returns guard status in the upper u32 and the module
result in the lower u32. Check the guard first. Each buffer is a pointer/length
pair, at most 1 MiB, backed by a live allocation. Readonly ranges may overlap;
mutable output must be disjoint from inputs. Unaligned storage is supported.
All validation and capacity checks precede writes. Rejections preserve all
bytes, and success preserves unused output tails. A larger configured limit
allows measurement above 1 MiB but cannot enlarge the ABI output ceiling.

## Qualification

Eight tests run without skips. Live qualification made 5,856 measured native
length/encode calls and 2,928 unchanged original Rust calls, plus alignment and
guard probes. Comparisons include exact bytes and rejection atomicity.

Coverage includes all 65,536 PCM16 samples using independent committed G.711
fixtures, all encoded byte values, provider fields, Base64 padding, escaped IDs,
all output capacities for representative messages, empty input, error precedence,
wire-limit equality, 1 MiB inputs, converted-size limits and 1,500 deterministic
varied cases. Default tests need no Rust and use independent wire objects and
fixtures; live comparisons supplement them.

The test-only builder copies unchanged original sources and checks dependency
identity/checksums against Cargo.lock. Tests verify original source and built
library hashes before loading the oracle.

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned-hepta \
python3 -B hia/tests/test_telephony_audio_native.py \
  --build-original-oracle /tmp/new-audio-oracle \
  --cargo /absolute/path/to/cargo --rustc /absolute/path/to/rustc \
  --report /tmp/telephony-audio-report.json
```

Omit oracle options for default execution, or select a verified build with
`--oracle-library`. Reports explicitly record live-oracle use.

Outgoing audio and control serialization are native. Incoming provider schemas,
generic transport-message serialization, network transmission, buffering and
asynchronous ownership remain separate acceptance work.
