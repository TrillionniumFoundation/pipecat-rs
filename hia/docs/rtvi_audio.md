# Native RTVI audio messages

`protocol/rtvi_audio.hia` implements the raw PCM16 audio construction path in
[`rtvi.rs`](../../rust/crates/pipecat-protocol/src/rtvi.rs):
`RawAudioData::from_pcm16`, `Envelope::client`, envelope serialization, and the
audio-message counter behavior of `RtviClientCodec::encode_audio`. Its composed
Base64 encoder and integer decimal conversion execute as HIA machine code.
The module has no JSON, Base64, allocation or network callbacks into Rust or
Python. Hosted Python builds the library and drives its execution tests.

## Wire contract

The accepted PCM input is little-endian signed 16-bit interleaved audio. The
sample rate must be a positive `u32`; the channel count must be in `1..=65535`.
The byte length must be divisible by twice the channel count. An empty audio
buffer is accepted when its format is valid. The native interface uses a `u32`
channel argument and explicitly rejects values above the original `u16` domain.

Output follows the original default `serde_json` configuration, including the
envelope's field order and the alphabetical keys of its intermediate data map:

```json
{"label":"rtvi-ai","type":"raw-audio","id":"1","data":{"base64Audio":"","numChannels":1,"sampleRate":8000}}
```

Base64 uses the standard padded alphabet. IDs use unsigned decimal strings.
The stateless entry accepts all `u64` IDs, including zero. The client entry
starts at ID 1 and commits the new counter only after successful encoding.

The JSON wire message is limited to 1,048,576 bytes, independently of each
borrowed range's ABI limit. Input close to 1 MiB can exceed that wire limit
after Base64 expansion. The length entry returns the actual required JSON
length for every admitted input; an encoding entry refuses an oversized wire
message even if its destination could otherwise hold it.

## Native entries

```c
uint64_t pc_rtvi_raw_audio_len(const void *pcm, uint64_t pcm_len,
                               uint32_t rate, uint32_t channels, uint64_t id);
uint64_t pc_rtvi_raw_audio_encode(const void *pcm, uint64_t pcm_len,
                                  uint32_t rate, uint32_t channels, uint64_t id,
                                  void *out, uint64_t out_len);
uint64_t pc_rtvi_client_init(void *state, uint64_t state_len);
uint64_t pc_rtvi_client_encode_audio(void *state, uint64_t state_len,
                                     const void *pcm, uint64_t pcm_len,
                                     uint32_t rate, uint32_t channels,
                                     void *out, uint64_t out_len);
```

The high return word is the shared borrowed-buffer ABI status. The low word
is the number of output bytes on encode success, required bytes for the length
entry, or zero for successful initialization. Error results are:

| Low word | Meaning |
| --- | --- |
| `0x80000001` | Invalid PCM rate, channels or frame alignment |
| `0x80000002` | Destination or initial state capacity is insufficient |
| `0x80000003` | Client state has the wrong size or signature |
| `0x80000004` | Client message ID is exhausted |
| `0x80000005` | Encoded JSON exceeds the original 1 MiB wire limit |

The client state occupies its first 16 bytes: the eight-byte signature
`HIARTVI1`, followed by the last successfully allocated little-endian `u64` ID.
Initialization sets that ID to zero and preserves any tail bytes. Unaligned
state storage is supported. Client-state validation precedes PCM validation;
PCM validity precedes ID exhaustion, then the wire limit and destination
capacity. All refusals preserve the entire supplied state and destination.
Successful encoding preserves the output tail.

The original public API returns an owned `String` and has no caller-capacity
failure. The borrowed HIA API adds that capacity refusal with transactional
counter behavior: callers can retry with sufficient capacity without consuming
an ID. No claim is made that the Rust owned-string API exposed this extra error.

Each borrowed range is at most 1 MiB. Mutable ranges must be disjoint from one
another and the input. The caller supplies live allocations and serializes
access to each client state. The wrapper checks numerical bounds and overlap,
not allocation provenance or synchronization.

## Qualification and reproduction

```sh
export PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta
python3 -B hia/tests/test_rtvi_audio_native.py
python3 -B hia/tests/test_rtvi_audio_native.py \
  --build-original-oracle /tmp/pipecat-rtvi-audio-oracle \
  --cargo /absolute/path/to/cargo --rustc /absolute/path/to/rustc \
  --report /tmp/pipecat-rtvi-audio-test.json
```

The reference build copies the original RTVI source byte for byte, extracts the
unchanged `DtmfDigit` declaration and supplies only its surrounding error/limit
plumbing and a C test boundary. All resolved dependency versions, sources and
checksums must match `rust/Cargo.lock`; its receipt binds the reference inputs
and artifact. It does not build or qualify the entire original Rust workspace.

The eight native tests passed 1,654 actual original-library comparisons. They
exercise 1,200 deterministic random messages, all decimal ID widths including
`u64::MAX`, channel counts above 32,767, stateful ID sequences, Base64 padding,
the exact wire-size boundary, malformed formats, capacity failures, unaligned
state and foreign-buffer refusals. Counter exhaustion is tested by seeding the
caller-owned HIA state; the original codec's private counter is not modified.
The normal test run always executes these native cases and compares expected
bytes; the separately requested Rust build adds the original-library oracle.

RTVI envelope parsing, other client commands, server events, transport sessions
and asynchronous client ownership remain separate work. This module completes
the documented audio-encoding boundary, not the complete RTVI application.
