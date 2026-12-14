# Native RTVI Envelope parser

`hia/protocol/rtvi_envelope.hia` implements the admission and field extraction performed by the original Rust `Envelope::parse` and `Envelope::parse_with_limit`, within the native borrowed-buffer limit of 1 MiB. It handles the actual derived Serde struct representation, including positional arrays and the distinct rules for ignored unknown fields.

The implementation is composed HIA. It calls the existing JSON, JSON Value, JSON string, and UTF-8 routines directly. The produced shared library imports only `abort`; it has no Rust parser, Python callback, host JSON parser, heap allocation, or network operation at runtime. Rust is used only to build the independent test oracle from unchanged original sources.

## Entry points

```text
pc_rtvi_envelope_parse(
    source: readbuf,
    work: mutbuf,
    metadata: mutbuf
) -> u32

pc_rtvi_envelope_parse_with_limit(
    source: readbuf,
    limit: usize,
    work: mutbuf,
    metadata: mutbuf
) -> u32
```

Both functions return `0` on success and write exactly 128 bytes of metadata. The first applies the original 1,048,576-byte default wire limit. The second rejects when the source length exceeds its explicit limit; a limit equal to the source length is permitted.

Each borrowed buffer becomes a pointer followed by a 64-bit length in the C ABI. The second entry point places its 64-bit limit after the source pointer and length:

```c
uint64_t pc_rtvi_envelope_parse(
    const uint8_t *source, uint64_t source_length,
    uint8_t *work, uint64_t work_length,
    uint8_t *metadata, uint64_t metadata_length);

uint64_t pc_rtvi_envelope_parse_with_limit(
    const uint8_t *source, uint64_t source_length,
    uint64_t limit,
    uint8_t *work, uint64_t work_length,
    uint8_t *metadata, uint64_t metadata_length);
```

The C result packs the borrowed-buffer guard status into its upper 32 bits and the HIA result into its lower 32 bits. A zero upper half is required before interpreting the HIA result.

## Metadata

All sixteen words are unsigned 64-bit little-endian values. Unaligned metadata storage is supported.

| Byte offset | Meaning |
| --- | --- |
| 0 | Record version, currently `1`. |
| 8 | Root representation: `1` for an object, `2` for a positional array. |
| 16 | Present fields: bit 0 `label`, bit 1 `type`, bit 2 `id`, bit 3 `data`. Explicit null counts as present. |
| 24 | Non-null options: bit 0 means `id` is a string; bit 1 means `data` contains a Value. |
| 32 | Start of the quoted label token in the original source. |
| 40 | Label token length, including its quotes and any original escapes. |
| 48 | Start of the quoted type token in the original source. |
| 56 | Type token length, including its quotes and original escapes. |
| 64 | Decoded UTF-8 byte length of the type string. |
| 72 | Start of the quoted id token, or zero when the option is absent/null. |
| 80 | Id token length, or zero when absent/null. |
| 88 | Decoded UTF-8 byte length of id, or zero when absent/null. An empty present id also has decoded length zero; use the option flag. |
| 96 | Start of the data value, or zero when the option is absent/null. |
| 104 | Data token length, excluding surrounding whitespace, or zero when absent/null. |
| 112 | Data kind: `1` object, `2` array, `3` string, `4` number, `5` true, `6` false; zero when absent/null. |
| 120 | Maximum ignored-container stack depth used by this call. |

Offsets refer to the original borrowed source and remain valid while that source is live and unchanged. The parser does not retain pointers. The label always decodes to `rtvi-ai` after success.

A caller can decode type/id with `pc_json_string_unquote_range(source, start, start + length, output)` from the existing string module. It can query a data object or array using the corresponding existing JSON access range API. Neither operation requires host slicing or a second host parser.

Metadata deliberately retains source spans. It does not allocate a Rust-compatible `Envelope`, build an owned JSON tree, normalize whitespace, reorder keys, or convert floating-point numbers. Field presence, root representation, and stack usage are additional native observations; Serde's owned result does not retain them.

## Exact typed parsing rules

The reference is the original [rtvi.rs](../../rust/crates/pipecat-protocol/src/rtvi.rs), its original [Cargo.lock](../../rust/Cargo.lock), and the exact locked dependencies `serde 1.0.229`, `serde_json 1.0.151`, and `base64 0.22.1`.

An object requires `label` and `type`, each a strict Unicode string. `id` is an optional strict Unicode string; omission and JSON null both produce no id. `data` is an optional default `serde_json::Value`; omission and JSON null both produce no data. An empty id is accepted. An empty type fails validation after the complete message has been deserialized. A nonempty unknown type is accepted by Envelope parsing; dispatching it as a client command or server event is a separate operation.

Field names are matched after JSON unescaping. Thus `"type"` and `"\u0074ype"` identify the same field. Every duplicate known field fails, including repeated null id/data fields and escaped-equivalent names. Unknown names can occur repeatedly.

Derived Serde structs also accept positional arrays. The slots are `[label, type, id, data]`. Two, three, or four elements are accepted when their types are valid. Omitted trailing options default to none. Fewer than two or more than four elements fail. The parser preserves this behavior even though normal RTVI messages use objects.

The complete document must finish successfully before label/type validation and metadata publication. Trailing JSON values, trailing commas, invalid later fields, and malformed suffixes cannot be hidden by an earlier valid label and type. Invalid label plus a JSON failure reports a JSON failure, because the original invokes `validate()` only after `serde_json::from_slice` succeeds.

### Known strings and data

Outer object field names, label, type, id, and all strings/keys within data require valid UTF-8 and valid paired Unicode escapes. Raw control characters and malformed escapes fail.

Data uses default Serde JSON Value numeric admission, including its actual overflow behavior. The HIA JSON Value module's integer-only range admission is reused; this is not a general `f64` conversion. For example, the actual default parser rejects `1.7976931348623158e308`, while it accepts `1.7976931348623157e308`.

The outer Envelope consumes one level of Serde's recursion budget. Therefore a data value can contain at most **126 nested objects/arrays**. A standalone default Value permits 127. Both object and positional-array envelopes enforce the 126-container data bound. Scalar values do not consume a container level.

Duplicate keys inside data retain ordinary Value semantics. Admission checks every occurrence; a later duplicate does not hide a malformed string or out-of-range number in an earlier value. The borrowed data span preserves the original duplicates, and the existing JSON object access routine supplies the last decoded-key match when a caller queries it.

### Ignored unknown values

The original derived struct sends unknown field values to `IgnoredAny`. In locked `serde_json`, `de.rs::ignore_value` uses an explicit scratch stack, its numeric routines check lexical grammar without converting numbers, and `read.rs::ignore_str` consumes valid escape syntax without decoding Unicode.

The native parser follows those rules independently of strict Value validation:

- `1e9999` and arbitrarily long lexically valid exponents are accepted when ignored.
- Raw invalid UTF-8 bytes inside ignored strings are accepted.
- Unpaired `\uD800` or `\uDC00` escapes inside ignored strings are accepted.
- The same permissive ignored-string rules apply to keys within ignored objects.
- Containers in ignored values have no 127-level Value recursion limit.
- Delimiters, matching bracket types, commas, colons, literal spelling, number grammar, control characters, escape selectors, and four hexadecimal digits after `\u` remain checked.

These behaviors are intentional compatibility with the original byte-slice parser. They must not be generalized to known fields or to outer field names. For example, an outer unknown field whose name contains invalid UTF-8 still fails, even though invalid UTF-8 inside that field's value may be ignored successfully.

This distinction prevents using `pc_json_value_validate` on the whole Envelope. Doing so would incorrectly reject original messages containing deeply nested, nonfinite, or non-Unicode ignored values.

## Caller-owned work area and atomicity

Ignored containers use one work byte per currently open container. Array/object bracket types are retained there and every closer is checked. This is iterative HIA code and does not recurse with ignored nesting depth.

For any source of length `n`, `floor(n / 2)` work bytes are sufficient: each nested container requires an opener and a closer in a valid document. A caller can provide less when its protocol bounds are known. Zero bytes suffice when no ignored containers are encountered, including messages with deeply nested known data and ignored scalar values.

An insufficient work area returns the workspace error. It may be observed before a later JSON error because the native caller has imposed an additional resource bound. Empty ignored arrays/objects use one work byte in this implementation. The work area is scratch storage: bytes below the maximum depth may change on either success or failure. Bytes beyond the highest visited depth remain untouched.

The **metadata output is atomic**. It is untouched on every JSON, label, type, wire-limit, work-capacity, or metadata-capacity failure. All 128 bytes are written only after the whole message, semantic label/type checks, and metadata capacity have passed. Bytes after the record remain untouched. Source bytes are always read-only.

Borrowed-buffer guard failures occur before the HIA body, so those failures leave both work and metadata untouched. Mutable work and metadata must be mutually disjoint and must not overlap the source, even on a path which would not use one of them. The foreign caller supplies live allocations of the declared lengths.

## Results and bounds

| Low 32-bit result | Meaning |
| --- | --- |
| `0` | Success; 128-byte metadata record published. |
| `0x80000001` | Original JSON/deserialization failure category: malformed syntax, invalid known Unicode, wrong field type, missing required field, duplicate known field, data numeric overflow, or data recursion exhaustion. |
| `0x80000002` | Metadata buffer is shorter than 128 bytes after successful parsing and validation. |
| `0x80000003` | Caller work area cannot hold the next ignored-container frame. |
| `0x80000004` | Original `InvalidField("RTVI label")`. |
| `0x80000005` | Original `InvalidField("RTVI type")`, meaning an empty type. |
| `0x80000006` | Original message-size failure for the requested limit. |

The JSON failure category does not reproduce Serde's human-readable error text, line number, or column number.

Upper-half ABI guard results are `1` for an extent over 1 MiB, `2` for null plus nonzero length, `3` for address-plus-length overflow, and `4` for overlapping mutable ranges. The low half is zero on those refusals.

All three borrowed extents are limited to 1 MiB by the pinned current native ABI. The original `parse_with_limit` can accept a custom limit above 1 MiB, while this native entry point cannot receive a source above its ABI extent ceiling. Its explicit `limit` argument can contain any `usize` value; within the supported source extent, its size comparison is exact. An oversized foreign source gets an ABI refusal before an original-style wire-limit result. Extending the borrowed ABI is a separate remaining capability.

## Independent qualification

`hia/tests/rtvi_envelope_oracle.rs` calls the unchanged original `Envelope::parse` and `Envelope::parse_with_limit`. `build_rtvi_envelope_oracle.py` uses the shared original-RTVI builder with the `envelope` profile. That builder copies `rtvi.rs` unchanged, extracts the unchanged original DTMF enum, copies the original lock, builds a test-only library, and checks every resolved package's version, source, and checksum against that lock. The receipt binds the original sources, lock, bridge, dependency list, compiler versions, and shared-library hash.

The checked-in `data/rtvi_envelope_oracle.json` contains **1,027 actual original outcomes**. Every default test run verifies its input/dependency provenance and canonical corpus hash, then executes those cases against native HIA. A missing corpus or changed provenance fails the suite. Python's independent JSON decoder recovers source spans for ordinary controls; known-span controls cover ignored nesting beyond Python's safe recursion range.

The verified live run passed **10 tests with zero skips**, with:

- 12,762 original Envelope calls and 1,439 additional original Value canonicalizations of selected data spans.
- 1,024 raw-byte context checks, covering all byte values in ignored strings, data strings, id strings, and outer field names.
- All 2,048 unpaired surrogate code units, in ignored values, data values, and outer names.
- Both root representations, arbitrary field order, escaped-equivalent names, duplicate known/null fields, repeated unknown fields, and late malformed suffixes.
- Exact data recursion boundaries, huge ignored exponents, finite/overflow number controls, 3,000 additional deterministic input mutations, and the mandatory recorded mutation corpus.
- Iterative ignored nesting through the largest depth that fits the 1 MiB source bound, plus mixed object/array stacks and stack-capacity failures.
- Every insufficient metadata capacity from 0 through 127 bytes, exact 1 MiB inputs, explicit size limits, unaligned metadata, and 26 ABI guard refusals.

The live run took 2.724 seconds using prebuilt native HIA. The default run passed the same 10 tests with zero skips in 0.930 seconds, executing 9,897 native calls without Rust installed. Live-only extra mutation comparisons are additional evidence; mandatory original golden comparisons always run.

### Reproduce the native tests

From the repository root:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
python3 -B hia/tools/build.py \
  --module protocol/rtvi_envelope \
  --output /tmp/pipecat-envelope-native

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-envelope-native \
python3 -B hia/tests/test_rtvi_envelope_native.py \
  --report /tmp/pipecat-envelope-default-report.json
```

### Rebuild and run the actual original oracle

Use the Rust toolchain required by the original locked dependencies. The qualified run used `rustc 1.98.0` and `cargo 1.98.0`. Cargo needs its locked crates cached locally or network access to fetch them.

```sh
python3 -B hia/tests/build_rtvi_envelope_oracle.py \
  --output /tmp/pipecat-envelope-original \
  --cargo /path/to/cargo \
  --rustc /path/to/rustc

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-envelope-native \
PIPECAT_RTVI_ENVELOPE_ORACLE=/tmp/pipecat-envelope-original/target/release/libpipecat_rtvi_envelope_original_oracle.so \
python3 -B hia/tests/test_rtvi_envelope_native.py \
  --report /tmp/pipecat-envelope-live-report.json
```

Re-recording the golden corpus is an explicit maintenance action, not a normal test behavior:

```sh
python3 -B hia/tests/test_rtvi_envelope_native.py \
  --write-golden \
  --oracle /tmp/pipecat-envelope-original/target/release/libpipecat_rtvi_envelope_original_oracle.so
```

An explicit oracle path that is missing, fails to load, has a mismatched hash, or disagrees with original-source/lock provenance causes a failure. It is never silently skipped.

## Scope remaining

This module closes typed Envelope syntax/admission and borrowed field extraction within the current ABI bounds. It does not implement all `ClientCommand`/`ServerEvent` schemas, command-specific validation, owned Value materialization or general floating-point conversion, arbitrary larger custom message limits, network transport, or asynchronous runtime ownership. Those remain distinct parts of the full rewrite.

