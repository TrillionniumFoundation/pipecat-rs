# Native RTVI PCM receive boundary

`protocol/rtvi_receive.hia` implements the decoded audio behavior of
`RawAudioData::decode` and `RawAudioBatchData::decode` from the original
[`rtvi.rs`](../../rust/crates/pipecat-protocol/src/rtvi.rs). The same PCM
validation applies to the `BotTtsAudio` event's audio field. The input to these
entries is the already decoded Base64 string content; JSON envelope/schema
parsing and escaped-string extraction remain separate steps.

The module composes native Base64 and the existing [RTVI format helper](rtvi_audio.md).
The sample rate is a positive `u32`, channels are in `1..=65535`, and each
decoded record has a byte length divisible by `2 * channels`. Empty records
are valid. Base64 must be canonical standard-alphabet text with required
padding and zero discarded bits. There are no runtime Rust, Python or codec
callbacks, and the kernels allocate no storage.

## Single record entries

```c
uint64_t pc_rtvi_audio_decoded_len(const void *wire, uint64_t wire_len,
                                  uint32_t rate, uint32_t channels);
uint64_t pc_rtvi_audio_decode(const void *wire, uint64_t wire_len,
                             uint32_t rate, uint32_t channels,
                             void *out, uint64_t out_len);
uint64_t pc_rtvi_audio_decoded_range_len(const void *wire, uint64_t wire_len,
                                        uint64_t start, uint64_t length,
                                        uint32_t rate, uint32_t channels);
uint64_t pc_rtvi_audio_decode_range(const void *wire, uint64_t wire_len,
                                   uint64_t start, uint64_t length,
                                   uint32_t rate, uint32_t channels,
                                   void *out, uint64_t out_len);
```

The range entries select exactly one complete Base64 record; other bytes in
the supplied source are ignored. All selected-range, encoding and PCM-format
checks complete before output writes. Success returns the required or written
byte count. Insufficient capacity preserves the complete output, allowing a
retry with a larger buffer. A successful decode preserves its unused tail.

## Batched records

```c
uint64_t pc_rtvi_audio_batch_len(const void *wire, uint64_t wire_len,
                                const void *index, uint64_t index_len,
                                uint32_t rate, uint32_t channels);
uint64_t pc_rtvi_audio_batch_decode(const void *wire, uint64_t wire_len,
                                   const void *index, uint64_t index_len,
                                   uint32_t rate, uint32_t channels,
                                   void *out, uint64_t out_len,
                                   void *spans, uint64_t spans_len);
```

The index is an ordered sequence of 16-byte little-endian records. Each contains
`source_offset:u64` and `encoded_length:u64`. Its byte length must be a multiple
of 16. Entries may repeat, overlap or visit source ranges in any order; each is
decoded independently in index order. The original batch owns a vector of
strings, whereas this boundary borrows one source and these explicit spans.

Success writes concatenated PCM bytes and an equally sized 16-byte-record
output table containing `decoded_offset:u64` and `decoded_length:u64`. Empty
records retain a zero-length table entry. The return is the total PCM byte
count; the item count is `index_len / 16`. The whole batch, including its last
record, is validated before either output changes. Invalid format is rejected
even for an empty batch, matching the original decoder.

Every borrowed range is capped at 1 MiB. A batch's total decoded bytes must
also fit 1 MiB. This total may exceed the source length when spans are repeated.
The required size is accumulated without truncation across every admitted
record; invalid records take precedence over the final total-size refusal.
The total-size and caller-capacity limits are explicit extensions of this
borrowed API; the original Rust method returns owned vectors.

## Results and ownership

Inspect the high 32-bit ABI status before the low Core word. The high word
uses the shared [bounds, null, overflow and overlap contract](protocol.md#foreign-call-contract).

| Low result | Meaning |
| --- | --- |
| `0..=1048576` | Required/written PCM bytes |
| `0x80000001` | Invalid index/range, Base64, rate, channels or PCM alignment |
| `0x80000002` | Insufficient PCM or span-table destination capacity |
| `0x80000005` | Total batch PCM exceeds the 1 MiB result bound |

All output buffers stay unchanged on any refusal. On success their unused
tails stay unchanged. Both mutable outputs must be disjoint from each other
and both inputs. Read-only source and index may alias. Callers retain live
allocations and keep the input stable throughout the call; wrapper checks do
not establish allocation provenance or synchronization.

## Reproduction

The eight-test suite passed 1,966 calls paired with the actual original Rust
library. It includes 1,200 random selected-range records, 500 random batches,
160 encoding/decoding round trips and the full 65,536-entry span-table bound.

```sh
export PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta
python3 -B hia/tests/test_rtvi_receive_native.py
python3 -B hia/tests/test_rtvi_receive_native.py \
  --build-original-oracle /tmp/pipecat-rtvi-receive-oracle \
  --cargo /absolute/path/to/cargo --rustc /absolute/path/to/rustc \
  --report /tmp/pipecat-rtvi-receive-test.json
```

The reference builder copies the original RTVI module without modifying it and
requires dependency identities to match the original lockfile. Its C boundary
maps borrowed spans to original strings and copies the original decoded vectors
only after the HIA-specific capacity/result checks. The test suite compares
native bytes and refusal atomicity against independent standard-library
expectations and, when requested, this actual Rust library. It exercises single
and batched records, selected ranges, repeated/out-of-order entries, late
invalid records, full unsigned channel bounds, exact resource limits, output
canaries and encoding/decoding composition. This qualification does not establish
JSON schema, transport, asynchronous ownership or a complete RTVI client.
