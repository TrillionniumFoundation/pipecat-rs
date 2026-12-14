# Native AWS EventStream codec

`protocol/aws_eventstream.hia` implements the bounded codec in
`rust/crates/pipecat-aws-common/src/eventstream.rs`. CRC32, header traversal,
UTF-8 admission, duplicate-name checks, numeric decoding, string-header encoding,
AudioEvent construction and string-header lookup execute in direct HIA machine
code. The only source dependency is `protocol/utf8`. There is no host codec,
Rust callback, allocation, assembly carrier or network operation in this module.

This implements the codec boundary within the documented foreign-buffer profile.
AWS authentication, HTTP/TLS sessions, service streaming, cancellation and the
rest of `pipecat-aws-common` remain separate integration work.

## Preserved wire behavior

- Both prelude and whole-message CRCs use reflected IEEE CRC32, including the
  original initial/final XOR. A complete message has at least 16 bytes.
- The declared total must equal the complete supplied message length. Header
  bytes must fit before the terminal CRC and be at most 131072 bytes.
- At most 128 headers are admitted. The 129th-header limit is checked before
  parsing that header, matching the original error order.
- Names are nonempty UTF-8 with their wire byte length in one byte. Duplicate
  names are rejected by exact UTF-8 bytes; normalization is not applied.
- All ten header types are decoded. String values require UTF-8. Binary values,
  UUIDs and the payload may contain arbitrary bytes.
- Encoding accepts string headers, preserves their input order on the wire,
  rejects empty/overlong/duplicate names and values over 65535 bytes, and applies
  the original per-header size checks.
- AudioEvent encoding supplies the original `:content-type`,
  `:event-type` and `:message-type` headers. Its wire overhead is 104 bytes.
- Decoded descriptors are sorted by name bytes, matching iteration order of
  the original Rust `BTreeMap<&str, HeaderValue>`. The complete message remains
  borrowed; no copied string or owned Rust container is implied.

## Calling convention and capacity

Each readbuf/mutbuf parameter expands to `(pointer, uint64_byte_length)`.
Borrowed exports return a uint64 with foreign-buffer ABI status in high32 and
the Core result in low32. Check high32 first:

| ABI status | Meaning |
|---:|---|
| 0 | HIA function ran |
| 1 | A borrowed extent exceeds 1 MiB |
| 2 | Null pointer with a nonempty extent |
| 3 | Pointer-plus-length overflow |
| 4 | Mutable extent overlaps another nonempty input/output extent |

The caller supplies live allocations and keeps source bytes immutable during a
call. Numeric pointer checks do not prove allocation provenance. Read-only
inputs may overlap; mutable inputs must be disjoint. Unaligned bytes are
supported. No source pointer is retained by the module.

All output-producing functions check the whole input and required output size
before writing. Errors leave output bytes unchanged. Successful calls preserve
unused output capacity. Errors in the Core result are:

| Core result | Meaning |
|---:|---|
| `0x80000001` | Invalid wire grammar, CRC, UTF-8, duplicate, length, or descriptor |
| `0x80000002` | Insufficient output capacity |
| `0x80000003` | Original configured size/header-count limit exceeded |

Prelude header-length violations are invalid, as in the original source.
Encoding header-length excess is too large. Full decode checks supplied message
length against max_bytes before parsing. Prelude validation checks prelude
structure/CRC before max_bytes. CRC-only exports have no Core error sentinel:
every uint32 value is a valid checksum.

The 1 MiB foreign-buffer bound limits complete message decode/encode. It is
additional to the original configurable max_bytes and 128 KiB header bound.
A prelude can describe any admitted uint32 total, including `0xffffffff`,
because it does not allocate or receive that message. Callers using this codec
for complete messages should select max_bytes at or below 1 MiB.

## Exports

Signatures below show logical HIA parameters.

| Function | Parameters | Success |
|---|---|---|
| `pc_aws_crc32` | source readbuf | Finalized CRC32 |
| `pc_aws_crc32_extend` | previous u32, source readbuf | Finalized CRC32 after appending source |
| `pc_aws_eventstream_validate_prelude` | prelude readbuf, max_bytes u64, info mutbuf | 0; writes 16-byte info |
| `pc_aws_eventstream_validate` | message readbuf, max_bytes u64 | Header count 0–128 |
| `pc_aws_eventstream_decode` | message readbuf, max_bytes u64, info mutbuf | Header count; writes metadata and descriptors |
| `pc_aws_eventstream_header` | message readbuf, name readbuf, max_bytes u64, info mutbuf | 1 for a string header, 0 when absent or another type |
| `pc_aws_eventstream_encode` | descriptors readbuf, strings readbuf, payload readbuf, max_bytes u64, output mutbuf | Complete encoded byte count |
| `pc_aws_eventstream_encoded_size` | Same inputs as encode, info mutbuf instead of output | 0; writes required total/header bytes |
| `pc_aws_eventstream_audio` | payload readbuf, max_bytes u64, output mutbuf | Complete AudioEvent byte count |

The scalar `pc_aws_eventstream_decoded_bytes(count:u64) -> u64` returns
`32 + 48 * count` for 0–128 headers, and zero for invalid counts. It uses
the scalar ABI without a high32 wrapper.

CRC extension takes the previously finalized checksum. Start with zero.
An empty chunk preserves its previous checksum. Prelude validation requires
exactly 12 bytes; accumulating fewer bytes is the caller's responsibility.
After validating that prelude and enforcing the selected capacity, an
incremental transport may accumulate the declared total and call decode.
This is the same complete-prelude/complete-message boundary as the original
codec, not an asynchronous network reader.

### Prelude and encoded-size info

Two little-endian uint64 words:

1. Total complete message bytes.
2. Header wire bytes, excluding the 12-byte prelude and terminal CRC.

The size query can report a valid required size above 1 MiB when the inputs fit
their individual borrowed extents. Such a complete output is outside this
codec's foreign-buffer profile and cannot be encoded in one call.

### Decoded metadata and header rows

The output starts with four little-endian uint64 words:

1. Header count.
2. Payload byte offset in the original complete message.
3. Payload byte length.
4. Complete message byte length.

There are then count rows of six little-endian uint64 words:

1. Name offset in the original message.
2. Name byte length.
3. Wire type 0–9.
4. Value byte offset in the original message.
5. Value byte length.
6. Scalar value as uint64 bits, or zero for byte/string/UUID values.

| Wire type | Value | Width | Scalar representation |
|---:|---|---:|---|
| 0 | Bool true | 0 | 1 |
| 1 | Bool false | 0 | 0 |
| 2 | Signed byte | 1 | Sign-extended uint64 bits |
| 3 | Signed short | 2 | Sign-extended uint64 bits |
| 4 | Signed integer | 4 | Sign-extended uint64 bits |
| 5 | Signed long | 8 | Original two's-complement bits |
| 6 | Bytes | 0–65535 | 0 |
| 7 | UTF-8 string | 0–65535 | 0 |
| 8 | Signed timestamp | 8 | Original two's-complement bits |
| 9 | UUID | 16 | 0 |

For bool, the zero-length value offset is immediately after the type byte.
For variable-length values, it is after the two-byte big-endian length.
Every descriptor refers to the retained original message. Destroying or
modifying that storage invalidates the borrowed interpretation.

### String header lookup

The complete message is validated first. The requested name must be UTF-8.
The 16-byte info output contains value offset and value length for a found
string. Missing headers and headers of another type write two zero words
and return 0. A present empty string returns 1 with length zero.

### Encoding descriptors

The descriptor input is exactly a multiple of 32 bytes, with four
little-endian uint64 words per string header:

1. Name offset in the strings buffer.
2. Name byte length.
3. Value offset in the strings buffer.
4. Value byte length.

Only the selected ranges require UTF-8. All ranges are bounds checked before
use; selected read-only ranges may overlap. Neither offsets nor lengths wrap
to admit out-of-range bytes. Empty names are invalid; empty values are valid.

## Qualification

The default native tests use independently constructed typed messages and
Python zlib CRCs. They execute the emitted HIA library and check all header
types, signed extrema, sorted order, lookup semantics, arbitrary CRC chunks,
CRC/length failures, every truncation of selected frames, malformed UTF-8,
duplicate names, 128/129 headers, exact 131072-byte headers, exact 1 MiB messages,
encoding sizes, canaries, refusal atomicity and unaligned foreign buffers.

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_aws_eventstream_native.py
```

The optional live original oracle copies `eventstream.rs` byte for byte
and builds it with exact crc32fast/cfg-if versions and checksums from
`rust/Cargo.lock`. A test-only bridge exposes its accepted map and bytes
through the same descriptor representation. The oracle is never linked into
the HIA application module.

```sh
python3 -B hia/tests/build_aws_eventstream_oracle.py \
  --output /tmp/pipecat-aws-original --cargo /path/to/cargo --rustc /path/to/rustc

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
PIPECAT_AWS_EVENTSTREAM_ORACLE=/tmp/pipecat-aws-original/libaws_eventstream_oracle.so \
  python3 -B hia/tests/test_aws_eventstream_native.py
```

The builder uses Cargo offline and rejects unexpected dependency graphs. Its
receipt binds original source, original lock, bridge, resolved dependencies,
compiler versions and library hash. Tests verify that receipt before loading.
The test summary reports explicitly whether the live original oracle was used.
This independent source extraction does not establish whole-workspace Rust
qualification or remove the workspace's separate minimum-toolchain requirement.

The implementation run passed all 15 tests with zero skips and 982 paired calls
against the actual original Rust decoder, encoder and prelude validator.
The tests also execute CRC extension, string lookup and AudioEvent encoding
against independently constructed expectations. This establishes the described
codec boundary; it does not establish AWS provider or HTTP/TLS integration.
