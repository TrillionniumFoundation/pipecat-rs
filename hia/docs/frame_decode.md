# Borrowed native Pipecat protobuf Frame decoding

`protocol/frame_decode.hia` decodes all five Frame oneof variants from
[`pipecat-protocol/src/protobuf.rs`](../../rust/crates/pipecat-protocol/src/protobuf.rs):
Text (1), AudioRaw (2), Transcription (3), Message (4), and Interruption (5).
The decoder, protobuf wire traversal, UTF-8 checks and Message JSON admission
execute in composed HIA machine code. Python supplies compilation and test
calls; it does not decode application frames at runtime.

This interface returns validated scalar metadata and borrowed source spans.
It does not allocate Rust/Pipecat Frame objects, retain or authenticate native
capabilities, copy payload ownership, or implement transport/task lifetimes.

## Entry points

```c
uint64_t pc_frame_decode(const void *source, uint64_t source_len,
                         void *metadata, uint64_t metadata_len);
uint64_t pc_frame_decode_with_limit(const void *source, uint64_t source_len,
                                    uint64_t message_limit,
                                    void *metadata, uint64_t metadata_len);
```

The default message limit is 1,048,576 bytes, matching the original protocol
constant. A custom limit can reduce the accepted message size. The shared
borrowed ABI still limits each source/output range to 1 MiB even when a larger
custom limit is passed. Check the high 32-bit foreign-buffer ABI status before
interpreting the low 32 bits. A nonzero ABI status takes precedence over Core
results.

| Low result, when ABI status is zero | Meaning |
| --- | --- |
| 1–5 | Success; the selected oneof kind |
| `0x80000001` | Malformed protobuf, wrong known-field wire type, invalid UTF-8, invalid JSON/string, protobuf recursion refusal, or invalid PCM format |
| `0x80000002` | Output has fewer than 160 bytes |
| `0x80000003` | Message JSON exceeds its 127-container nesting limit |
| `0x80000004` | Message JSON number is outside the selected serde numeric admission profile |
| `0x80000005` | Message exceeds the supplied byte limit |
| `0x80000006` | No recognized Frame oneof member occurs |

Input-size admission precedes parsing. Output capacity is checked only after
the whole input and final Frame semantics are valid. Every failure preserves
all output bytes. Success writes exactly 160 bytes and preserves the tail.

## Metadata layout

The output contains twenty unsigned 64-bit little-endian words; unaligned
buffers are supported. Offsets are absolute positions in the original source.

| Word | Value |
| --- | --- |
| 0 | Metadata version, currently 1 |
| 1 | Oneof kind, 1–5 |
| 2 | Frame ID; zero for Message |
| 3–4 | Name offset and byte length |
| 5–6 | Text offset and byte length |
| 7–8 | PCM audio offset and byte length |
| 9 | Audio sample rate, after protobuf uint32 conversion |
| 10 | Audio channel count, after protobuf uint32 conversion |
| 11 | PTS presence, 0 or 1 |
| 12 | PTS value; zero when absent |
| 13–14 | Transcription user ID offset and byte length |
| 15–16 | Transcription timestamp offset and byte length |
| 17–18 | Message JSON offset and byte length |
| 19 | Complete source byte length |

Unspecified scalar/string fields receive their protobuf defaults. An absent
string has offset/length zero. An explicitly present empty string can retain
its actual zero-length source position. Unused fields of the selected kind
remain zero. JSON retains its original spelling, whitespace and duplicate
keys; this interface does not construct a JSON Value or convert its numbers.
The caller must retain the source unchanged for as long as any span is used.

## Merge and validation semantics

Repeated occurrences of the same oneof message merge their fields. A different
oneof kind replaces the accumulated message with that kind's defaults. Returning
to an earlier kind therefore starts again; unknown outer fields do not reset
the active kind. Within a message, the final occurrence of each scalar, string
or bytes field wins, including explicitly encoded zero and empty values.
Omitted fields retain the prior value during a same-kind merge. Optional PTS
preserves absent versus present-zero and stays present through later same-kind
messages that omit PTS. These rules follow the selected
[Prost 0.13.5 oneof implementation][oneof] and [field merge routines][encoding].

Every encountered known string must be valid UTF-8, even if a later field or
different oneof kind would replace it. PCM and JSON semantic validation run on
the final accumulated oneof, matching the original `Frame::parse` sequence.
Consequently a syntactically decoded, invalid-audio message replaced by Text
can be accepted, while an earlier malformed UTF-8 string cannot.

Audio sample rate and channel count must both be nonzero. PCM length must be
divisible by `2 * channels`; empty PCM is valid when its format is valid.
Prost decodes a uint64 varint and casts for uint32 fields, so overrange sample
rate/channel values wrap to their low 32 bits before PCM validation. The
native decoder preserves that behavior rather than introducing a stricter
numeric-field rule.

Unknown fields use all valid protobuf wire types and matched groups; their
length-delimited payloads are opaque. Known fields require their declared
wire type. Key/tag limits, uint64 overflow, truncation and standalone or
mismatched end-group tags are checked. Numerically valid overlong varints are
accepted. The Frame-specific traversal uses Prost's default recursion budget
of [100][prostlib], including the debit for entering a known Frame message.
End-group markers terminate their parent without an extra skip operation.
Tests cover both empty nested groups and groups containing a leaf at the exact
boundary. This differs intentionally from the generic wire scanner's separate
127-group budget.

Message admission composes `protocol/json_value.hia`: complete JSON grammar,
Unicode scalar strings, 127 simultaneously open arrays/objects, and the chosen
default serde number-range rules. It does not promise binary64 value conversion
or rounding output, arbitrary-precision feature behavior, a typed application
schema, or semantic equality between differently spelled JSON values.

## Verification

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta \
  python3 -m unittest discover -s hia/tests -p test_frame_decode_native.py -v
```

To additionally compile and execute the actual original Rust parser, use a
new directory and an installed Cargo/Rust toolchain:

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta \
  python3 hia/tests/test_frame_decode_native.py \
  --build-original-oracle /tmp/pipecat-prost-original \
  --report /tmp/pipecat-frame-decode-test.json
```

`--cargo` and `--rustc` select explicit toolchain executables when needed.
The reference builder copies the original `protobuf.rs` byte for byte,
compiles its existing Prost derives, `Frame::parse_with_limit` and validation,
and adds only crate-level error/size plumbing and an FFI bridge. It seeds
dependency resolution from the repository's Rust lock and rejects a dependency
whose version, source or checksum differs. It retains build logs, compiler
versions, source/bridge/dependency identities and the library hash in
`oracle-build.json`. Cargo may fetch the locked reference dependencies.

An existing oracle can be selected with `--oracle-library`, or with
`PIPECAT_PROTOBUF_ORACLE` for unittest discovery. Every native decode then
compares acceptance with the original; successful decoded values are compared
against the original parser's canonical re-encoding. Rejection text and error
precedence within malformed JSON are not claimed identical. The Rust oracle
is a separate test reference and is never linked into the HIA module.

The suite executes original wire goldens, all five variants and defaults,
same-kind merges and kind replacement, last-value empty/zero overwrites,
UTF-8 rejection before replacement, final-kind PCM/JSON admission, PTS
presence, uint32 wrapping, unknown fields/groups, exact recursion boundaries,
malformed suffixes, custom size limits, output atomicity, canaries and ABI
refusals. An independently written byte reader and message model checks
1,500 deterministic merge streams plus one mutation of each stream.
The recorded initial original-parser replay passed all eleven tests and
3,110 paired calls using Rust/Cargo 1.98.0, Prost 0.13.5 and serde_json 1.0.151;
all eighteen resolved dependency versions/checksums matched the original lock.
The maximum 1 MiB input is also executed, not just inferred from ABI metadata.

Build receipts bind the Frame module and every protobuf, UTF-8 and JSON source
dependency. The generated native module uses no Rust/C/LLVM/assembler fallback.
These tests establish the documented borrowed decoder contract, not complete
typed Frame ownership or live protocol transport integration.

[oneof]: https://github.com/tokio-rs/prost/blob/v0.13.5/prost-derive/src/lib.rs
[encoding]: https://github.com/tokio-rs/prost/blob/v0.13.5/prost/src/encoding.rs
[prostlib]: https://github.com/tokio-rs/prost/blob/v0.13.5/prost/src/lib.rs
