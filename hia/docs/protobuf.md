# Native protobuf wire primitives

`protocol/protobuf.hia` validates and indexes protobuf wire fields in HIA machine
code. Its source contract is the wire format used by
`rust/crates/pipecat-protocol/src/protobuf.rs`; the existing frame golden bytes
are exercised unchanged by the native tests.

The implementation accepts uint64 varints, fixed64, length-delimited, fixed32,
and matched start/end groups. It rejects tag zero, tags beyond the 29-bit field
number limit, invalid wire types, truncated values, varint overflow, mismatched
or unterminated groups and standalone end-group tags. Overlong but numerically
valid varints are accepted. At most 127 nested groups are admitted. Every input
and output range remains bounded by the 1 MiB borrowed-buffer ABI.

| Function | Result when ABI status is zero |
| --- | --- |
| `pc_pb_varint_size(value:u64)` | Scalar length, 1 through 10 |
| `pc_pb_varint_encode(value:u64, output:mutbuf)` | Written byte length |
| `pc_pb_varint_decode(source:readbuf, info:mutbuf)` | Consumed length; writes the uint64 value to the first eight little-endian info bytes |
| `pc_protobuf_validate(source:readbuf)` | Number of top-level fields |
| `pc_protobuf_scan(source:readbuf, descriptors:mutbuf)` | Field count; writes 32 bytes per field |

The four words of each descriptor are little-endian uint64 values: field
number, wire type, value-or-offset, and length. For varints, value-or-offset is
the decoded integer and length is zero. For fixed64/fixed32 it is the decoded
integer and length is eight/four. For length-delimited fields and groups it is
the payload offset into the original input; length excludes the field header
and, for groups, the matching end tag. Borrowed offsets are valid only while
the caller retains that original input.

Borrowed exports return `uint64_t`: check the high 32-bit HIA ABI status before
using the low 32-bit result. Low result `0x80000001` means malformed wire data;
`0x80000002` means output capacity is insufficient. Parse/capacity failures
leave output unchanged. Scanning performs complete validation before writing
any descriptor. Successful calls preserve output bytes after the returned
region. Empty generic messages are valid with zero fields.

This is the generic wire layer, not a complete Pipecat Frame deserializer.
It does not yet construct typed frame payloads, enforce oneof merge semantics,
validate MessageFrame JSON, or validate the PCM layout of AudioRawFrame. The
existing frame API's rejection of an empty oneof is therefore a separate gate.
The tests do preserve absent/present-zero PTS at the wire-descriptor level.

Run `python3 -B hia/tests/test_protobuf_native.py` with the pinned compiler
selected. Tests cover the original Text/Interruption wire goldens, PTS presence,
10,197 boundary/random uint64 values, 400 constructed random field streams,
all supported wire types, nested/mismatched groups, malformed suffixes after
valid prefixes, output atomicity, canaries and borrowed ABI rejection.
