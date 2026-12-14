# Native HIA streaming PCM reblocking

`stream.hia` implements byte-boundary-safe PCM buffering in caller-owned memory.
It accepts arbitrary input splits, including odd byte counts and partial
interleaved channel frames, and retains the unconsumed tail across calls.
Initializing with one frame per chunk provides the buffering behavior of
`PcmStreamDecoder`. Larger values provide the reblocking behavior of
`PcmChunker` from `rust/crates/pipecat-audio/src/stream.rs`.

The emitted output is contiguous PCM16LE bytes. For the decoder, the caller can
interpret those bytes as complete signed samples; for the chunker, it splits
the output into consecutive equal chunks. This ABI does not allocate Rust
`Vec<i16>` or `Vec<Vec<u8>>` values. Its capacity is explicit and bounded rather
than growing an unbounded heap buffer.

## Public functions

```c
uint64_t pc_pcm_stream_init(void *state, uint64_t state_bytes,
                            uint32_t rate, uint16_t channels,
                            uint32_t frames_per_chunk);
uint64_t pc_pcm_stream_push(void *state, uint64_t state_bytes,
                            const void *input, uint64_t input_bytes,
                            void *output, uint64_t output_capacity);
uint64_t pc_pcm_stream_flush(void *state, uint64_t state_bytes,
                             void *output, uint64_t output_capacity);
uint64_t pc_pcm_stream_finish(void *state, uint64_t state_bytes);
uint64_t pc_pcm_stream_pending(void *state, uint64_t state_bytes);
uint64_t pc_pcm_stream_reset(void *state, uint64_t state_bytes);
```

These functions use the borrowed-buffer ABI described in [README.md](README.md).
Each range has a 1 MiB ceiling, every mutable range must be disjoint from other
nonempty ranges, and the caller serializes access to a stream state.

Let `frame_bytes = 2 * channels` and
`chunk_bytes = frame_bytes * frames_per_chunk`. Allocate at least
`48 + chunk_bytes - 1` state bytes. The initializer rejects zero frames per
chunk, invalid rates/channels, or insufficient state capacity before writing.
All state header fields and tail bounds are validated before every operation.

| Function | Successful low-32-bit return | State effect |
| --- | --- | --- |
| `init` | 0 | Set validated format/chunk size; clear logical pending count |
| `push` | Emitted byte count, a multiple of `chunk_bytes` | Retain the remaining bytes, always less than one chunk |
| `flush` | Final tail byte count | Clear the tail only if it contains complete channel frames |
| `finish` | 0 only if no bytes remain | None; incomplete data can be completed by another push |
| `pending` | Buffered byte count | None |
| `reset` | 0 | Drop pending bytes, preserving the format/chunk size |

`push` first determines its entire output requirement. If the output is too
small, it consumes no input and leaves both state and output unchanged. The
caller can retry the same input with more output capacity or smaller input
chunks. This explicit backpressure is part of the bounded native profile.
`flush` likewise leaves its tail intact after either an incomplete-frame or
output-capacity error.

With ABI status zero, low-32-bit errors are `0x80000001` for incomplete frames,
`0x80000002` for insufficient state/output capacity, `0x80000004` for invalid
initialization parameters, and `0x80000007` for malformed or uninitialized state.
Nonzero high-32-bit values remain ABI errors and must be handled first.

## State format

The first 48 bytes contain six explicitly little-endian u64 words:

| Byte offset | Value |
| --- | --- |
| 0 | Magic bytes `HIAPCMS1` |
| 8 | Sample rate, in the range 1 through `UINT32_MAX` |
| 16 | Channel count, in the range 1 through 32767 |
| 24 | Bytes per channel frame, exactly twice the channel count |
| 32 | Bytes per emitted chunk, a positive multiple of frame bytes |
| 40 | Pending tail byte count, less than chunk bytes |

The tail starts at byte 48. Bytes beyond the logical tail are unused capacity;
resetting or draining the stream clears the count and does not overwrite that
unused capacity. The state never contains a native pointer or owns an allocation.

## Execution checks

`StreamNativeTests` in `hia/tests/test_audio_native.py` runs native code over
every split of a multichannel PCM fixture, hundreds of random byte chunks,
minimum state allocations, the maximum channel count, retryable partial-tail
and backpressure failures, reset, malformed-state fields, mutable alias rejection,
unaligned buffers, and canaries. The output is compared to independent byte
concatenation and integer reblocking rather than a HIA interpreter.
