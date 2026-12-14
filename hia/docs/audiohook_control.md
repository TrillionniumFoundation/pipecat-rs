# Native typed AudioHook control messages

The [HIA parser](../protocol/audiohook_control.hia) implements the original
Genesys AudioHook ControlMessage::parse admission and returns typed scalar
values plus borrowed source spans. It composes the existing JSON/string,
typed ignored-field, default Value, unsigned integer and exact decimal
modules. The emitted code performs parsing and semantic validation itself;
there is no production Rust, Python JSON parser or numeric callback.

The reference is the unchanged ControlMessage definition, its parse method
and parse_position in
[genesys.rs](../../rust/crates/pipecat-protocol/src/genesys.rs), with the
unchanged check_size function from
[lib.rs](../../rust/crates/pipecat-protocol/src/lib.rs). Tests compile those
selected original source regions with the exact Serde 1.0.229 and
serde_json 1.0.151 versions and dependency checksums from the original lock.

## Interface and resources

    pc_audiohook_control_parse(
        source: readbuf, limit: usize,
        work: mutbuf, numeric: mutbuf, fields: mutbuf, output: mutbuf
    ) -> u32

Success returns zero and writes a 192-byte record. The source is a complete
UTF-8 JSON document. A requested limit equal to its byte length is accepted.

- Fields is 192 bytes of scratch.
- Work is scratch for ignored-container nesting and decoded position text.
  max(source_length, 32) bytes is sufficient for every admitted source.
  Smaller buffers are accepted when the actual message needs less work.
- Numeric needs 2112 bytes when a present position reaches decimal conversion.
  It is unused for an omitted/null position.
- Output needs 192 bytes. It is unchanged on every failure.
- Larger mutable buffers preserve tails beyond their admitted working region.
  Source bytes remain unchanged.

Each borrowed extent is at most 1 MiB. A source at that limit is supported.
A custom limit above 1 MiB does not enlarge the common foreign ABI.
All allocations must remain live; source and mutable extents must satisfy the
common disjointness contract. Check the high32 ABI status before the low32
native result.

The work and fields buffers may change before a later failure. No partial
ControlMessage result is published. The numeric workspace preserves its tail
after byte 2111; fields preserves its tail after byte 191. On success the work
region after max(ignored_depth, decoded_position_length) is untouched.

## Original typed behavior

Objects require string version, string type, u64 seq and string id.
clientseq is an optional u64 and position an optional string. Omission and
explicit null mean no option. Parameters defaults to an empty map when
omitted; explicit null and non-object parameters are refused.

Derived Serde also accepts positional arrays in this exact order:

    [version, type, seq, clientseq, id, position, parameters]

Five, six or seven elements are accepted when their types and final semantic
checks pass. Missing trailing position/parameters use their original defaults.
The fourth slot still precedes required id, so omission of the required id
does not become a valid shorter sequence. Excess elements are refused.

Known names are matched after JSON unescaping. Duplicate known fields fail,
including escaped-equivalent names and repeated null options. Repeated unknown
names are allowed. Nested parameter-map duplicates preserve original Value
behavior: each occurrence must first be valid; later decoded-equivalent keys
are selected by existing JSON access routines.

After the entire document deserializes:

1. Version must equal the string 2.
2. Type and id must be nonempty, and seq must be positive.
3. A present position must pass the original finite, nonnegative PT...S parser.

The order matters. A later deserialization failure precedes an earlier wrong
version. A wrong version precedes an empty-envelope or bad-position result.
A malformed position precedes output publication. Nonempty unknown message
types remain admitted here; handshake dispatch is a separate operation.

Sequence and optional client sequence retain actual stored-u64 semantics.
Decimal or exponent spellings, negative zero, negative integers and values
outside u64 do not become integer fields merely because a floating conversion
would be numerically integral. A present clientseq of zero is valid.

Position parsing uses exact finite decimal conversion. Signed zero and a
negative decimal which underflows to negative zero retain their original
accepted behavior. Its IEEE bits are returned without host conversion.
See [position parsing and formatting](audiohook_position.md).

### Known Value and ignored unknown fields

Parameters is a strict default-serde JSON Value map: Unicode, numeric
finiteness and recursion admission apply to every contained value, including
values later replaced by duplicates. The outer control struct consumes one
level of the default recursion budget. Parameters may contain at most 126
simultaneously open containers, including its own object.

Unknown outer values follow the original IgnoredAny behavior. Lexically valid
very large exponents and unpaired Unicode escape sequences can be ignored.
Ignored containers use an iterative stack without the known Value recursion
limit. Grammar, delimiters, escape syntax and matching brackets remain checked.

ControlMessage::parse accepts a Rust str. The native entry therefore validates
UTF-8 for the complete wire source, including unknown strings, before typed
parsing. This differs deliberately from the existing RTVI byte-slice parser:
raw invalid UTF-8 in an ignored value is rejected here. An unpaired ASCII
Unicode escape in an ignored value can still be admitted because the source
bytes themselves are valid UTF-8.

## Output record

All 24 words are little-endian u64. A span is encoded as
(stop_offset << 32) | start_offset, with an exclusive stop. It refers to the
unchanged input bytes, including quotes and original escapes for strings.

| Byte offset | Meaning |
|---|---|
| 0 | Record version, 1 |
| 8 | Root representation: 1 object, 2 positional array |
| 16 | Present-field bits 0–6 in the field order below; explicit null counts |
| 24 | Non-null option bits: 1 clientseq, 2 position |
| 32 | Exact seq |
| 40 | Exact clientseq, or zero when absent/null |
| 48 | Binary64 position bits, or zero when absent/null |
| 56 | Maximum ignored-container stack depth |
| 64, 72 | Version span and decoded UTF-8 byte length |
| 80, 88 | Type span and decoded UTF-8 byte length |
| 96, 104 | Sequence token span and exact u64 value |
| 112, 120 | Non-null clientseq span and exact u64 value |
| 128, 136 | Id span and decoded UTF-8 byte length |
| 144, 152 | Non-null position span and decoded UTF-8 byte length |
| 160, 168 | Parameters span, or zero for default omission; auxiliary word zero |
| 176, 184 | Reserved, zero |

The field order is version, type, seq, clientseq, id, position, parameters.
Optional null tokens have zero spans while their presence bits remain set.
Use the option bits to distinguish absent position from positive zero and
absent clientseq from zero. A missing parameters span represents the default
empty map; a present empty object retains its source span.

The parser owns no heap Value tree and retains no foreign pointer. Spans remain
useful only while the input lives unchanged. Existing native string/access
APIs consume those spans without a host slice. The new JSON Number module can
materialize individual parameter numbers with the actual default-serde
rounding profile.

## Results

| Low32 result | Meaning |
|---|---|
| 0 | Complete success |
| 0x80000001 | UTF-8, JSON or typed-deserialization failure |
| 0x80000002 | Output shorter than 192 bytes after successful validation |
| 0x80000003 | Insufficient fields, ignored-stack, decoded-string or numeric scratch |
| 0x80000004 | Wrong AudioHook version |
| 0x80000005 | Empty type/id or zero seq |
| 0x80000006 | Invalid AudioHook position |
| 0x80000007 | Requested wire limit exceeded |

Wire size is checked first. Fields scratch admission precedes parsing; other
scratch requirements are checked when used. Caller-imposed resource refusals
may precede a later semantic failure. Error strings, source lines and columns
are not reproduced.

## Qualification

The mandatory compressed corpus contains 6939 actual original outcomes.
Default tests verify the original source, bridge, builder, generator,
dependency and corpus provenance. Every case compares the native result and,
on success, all 192 metadata bytes against independent source-token
observations combined with the actual original typed result.

Coverage includes object and positional forms; missing/default/null fields;
all known field types and duplicate-name variants; u64 boundaries; exact
position extremes; nested default Value depth and numeric rules; repeated
parameter keys; UTF-8 byte contexts; every unpaired surrogate code unit;
unknown iterative nesting; source limits; truncations; and deterministic
wire mutations.

The eight-test live qualification passed with zero skips:

- 7162 tracked native parser calls.
- 9501 actual original parser calls.
- 2535 included comparisons which reconstruct a valid control message from
  native spans and require the original typed result to remain identical.
- 20 foreign ABI refusal controls covering overlong/null extents and every
  mutable-overlap pairing.

Directed cases include the largest ignored-container depth fitting a full
1 MiB message, a position field filling a 1 MiB message, every output
capacity from zero through 191, exact/insufficient scratch, error precedence,
signed zero, canaries, untouched source and failure-output atomicity.
Both the default suite and source-bound full-tree qualification execute
machine code emitted from the recorded HIA dependency graph.

## Reproduce

    python3 -I -B hia/tools/build.py \
      --hepta /path/to/pinned/Hepta --module protocol/audiohook_control \
      --output /tmp/audiohook-control-native

    PIPECAT_HIA_BUILD_DIR=/tmp/audiohook-control-native \
      python3 -B hia/tests/test_audiohook_control_native.py

For actual original comparisons, build the standalone test oracle using
Rust/Cargo 1.98.0, with the locked crates cached or fetchable:

    python3 -I -B hia/tests/build_audiohook_control_oracle.py \
      --cargo /path/to/cargo --rustc /path/to/rustc \
      --output /tmp/audiohook-control-original

    PIPECAT_HIA_BUILD_DIR=/tmp/audiohook-control-native \
    PIPECAT_AUDIOHOOK_CONTROL_ORACLE=/tmp/audiohook-control-original/target/release/libpipecat_audiohook_control_original_oracle.so \
      python3 -B hia/tests/test_audiohook_control_native.py --require-oracle

The existing original Rust application remains a reference and migration
fallback. This module does not yet establish AudioHook sessions, accumulate
audio position, negotiate media/channels, execute resampling, serialize every
response, own full parameter Values or open a provider connection.
