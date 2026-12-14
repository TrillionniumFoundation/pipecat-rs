# Native JSON Value access

`protocol/json_access.hia` locates object fields and array elements in borrowed JSON and extracts the exact stored integers exposed by serde_json `Value::as_u64` and `Value::as_i64`. Success writes metadata containing an original byte span and kind. Object lookup additionally counts all matching decoded keys while returning the last matching value.

Every entry first admits the **entire selected document** through [JSON Value admission](json_value.md): complete syntax, strict UTF-8, surrogate handling, default numeric admission and the 127-container boundary. An early requested value cannot bypass an invalid later field or malformed suffix. Parsing, comparison and extraction run in direct HIA machine code without host callbacks or runtime allocation.

The target is [serde_json 1.0.151](https://github.com/serde-rs/json/tree/de8500740cdcabffb9734f503e4889def823cf10), default std, without float_roundtrip or arbitrary_precision. Its [number accessors](https://github.com/serde-rs/json/blob/de8500740cdcabffb9734f503e4889def823cf10/src/number.rs) and [parser](https://github.com/serde-rs/json/blob/de8500740cdcabffb9734f503e4889def823cf10/src/de.rs) determine the integer distinctions below.

## Interface

```text
pc_json_object_get(source: readbuf, key: readbuf, metadata: mutbuf) -> u32
pc_json_object_get_range(source: readbuf, start: usize, stop: usize,
                         key: readbuf, metadata: mutbuf) -> u32
pc_json_array_get(source: readbuf, index: u64, metadata: mutbuf) -> u32
pc_json_array_get_range(source: readbuf, start: usize, stop: usize,
                        index: u64, metadata: mutbuf) -> u32
pc_json_as_u64(source: readbuf, metadata: mutbuf) -> u32
pc_json_as_u64_range(source: readbuf, start: usize, stop: usize,
                     metadata: mutbuf) -> u32
pc_json_as_i64(source: readbuf, metadata: mutbuf) -> u32
pc_json_as_i64_range(source: readbuf, start: usize, stop: usize,
                     metadata: mutbuf) -> u32
```

Each buffer becomes a pointer and uint64 length in the native C ABI. usize is an unsigned 64-bit offset on the qualified Linux x86-64 target. The external uint64 result packs shared ABI status in its high 32 bits and Core status in its low 32 bits. **Core status zero means success.**

| Core status | Meaning |
| --- | --- |
| 0 | Success; exactly 32 metadata bytes written |
| 0x80000001 | Invalid JSON, UTF-8, surrogate, query-key UTF-8 or range bounds |
| 0x80000002 | Metadata capacity below 32 bytes |
| 0x80000003 | Value recursion boundary exceeded |
| 0x80000004 | Numeric range rejected by the selected Value profile |
| 0x80000005 | Object key absent or array index out of range |
| 0x80000006 | Wrong container type or requested stored integer unavailable |

Admission, query-key validation, container/lookup checks and integer checks precede the metadata-capacity check. Every error preserves the entire output. Success preserves bytes after the first 32 destination bytes. Source and key bytes remain unchanged. Detailed parser messages, line/column positions and error precedence for documents with several independent defects are outside the interface.

## Metadata and duplicate keys

Four unsigned 64-bit words are written in little-endian order:

| Byte offset | Field | Meaning |
| --- | --- | --- |
| 0 | kind | Selected JSON value kind |
| 8 | start | Absolute offset into the original source |
| 16 | length | Complete raw token byte length |
| 24 | Operation-specific result | Match count, zero or exact integer bits |

Kinds match the token scanner: object 1, array 2, string 3, number 4, true 5, false 6, null 7. Key-token kind 8 is never returned. Spans include string quotes or container delimiters and interior contents; adjacent whitespace and punctuation are excluded.

| Operation | Fourth word |
| --- | --- |
| Object lookup | Number of root-level fields whose decoded key equals the query |
| Array lookup | Zero |
| as_u64 | Exact unsigned integer |
| as_i64 | Exact signed integer's two's-complement bits |

Interpret the fourth word according to the operation used. Signed results can be read as little-endian signed 64-bit integers. Spans borrow the source, whose allocation must remain valid while its offsets are used.

The query contains decoded UTF-8 key bytes without JSON quoting or escapes. Comparison recognizes raw UTF-8, short escapes, escaped slash, Unicode escapes and valid surrogate pairs. NUL is valid in a query. Unicode normalization is not performed, so composed and decomposed keys remain distinct.

Every matching root-level key increments the count. The returned span belongs to the **last** matching field, including when different escape spellings decode to the same key. Nested-object keys do not contribute to the parent's count. Success has a positive count. Missing fields return status 0x80000005 with unchanged metadata; stale output must not be read as a zero count. A typed codec can reject duplicate known fields when a successful lookup's count exceeds one.

For this 22-byte source:

```json
{"x":0,"\u0078":[1,2]}
```

lookup of UTF-8 key x yields (kind=2, start=16, length=5, match_count=2). The actual Rust oracle checks selection through Value::as_object().get(key). A separate serde MapAccess visitor counts decoded String keys before they are collapsed into the Value map, independently checking occurrence counts.

## Arrays and borrowed range chaining

Array indices are zero based. An index at or above the element count, including UINT64_MAX, returns the missing status. Full admission precedes seeking, so requesting element zero still rejects a later invalid element.

Whole-input entries treat the complete source as the document. Range entries treat exactly [start, stop) as one complete logical document. Bounds require start <= stop <= source_len; empty intervals are invalid. Bytes outside the interval may be arbitrary, including invalid UTF-8. All content inside the interval, including its suffix, must be admitted.

Offsets remain absolute in the original source, supporting nested access without host slicing:

| Call on the example above | Returned words |
| --- | --- |
| Object lookup of x in the whole source | (2, 16, 5, 2) |
| Array index 1 in range [16, 21) | (4, 19, 1, 0) |
| Unsigned extraction in range [19, 20) | (4, 19, 1, 2) |

Nested objects work the same way, and string spans can be passed directly to [range unquoting](json_string.md).

## Exact stored-integer semantics

These entries reproduce as_u64/as_i64 for the selected default parser profile. They do not round floating-point numbers to integers. The parser's stored representation matters even when numerical values coincide.

| Accepted JSON | as_u64 | as_i64 |
| --- | --- | --- |
| 0 | 0 | 0 |
| -0 | Type status | Type status |
| 1 | 1 | 1 |
| -1 | Type status | -1 |
| 1.0, 1e0, 0e99999 | Type status | Type status |
| 9223372036854775807 | Exact value | Exact value |
| 9223372036854775808 | Exact value | Type status |
| -9223372036854775808 | Type status | Exact signed minimum |
| -9223372036854775809 | Type status | Type status |
| 18446744073709551615 | Exact unsigned maximum | Type status |
| 18446744073709551616 | Type status | Type status |

Negative zero, fractional/exponent spellings and finite integer overflow fallbacks are floats in this parser. Integer access returns the type status for them. A number such as 1e9999 fails Value admission first and returns the numeric-range status. Strings, booleans, null, objects and arrays return the type status after successful admission.

HIA classifies the admitted lexeme, accumulates a checked magnitude and emits exact integer bits, preserving the signed minimum. General binary64 conversion and floating-point serialization are separate capabilities.

## Bounds and typed-deserializer scope

Every source, key or metadata buffer has a 1,048,576-byte external extent limit. ABI status 1 means excessive extent, 2 null nonempty range, 3 pointer-plus-length overflow and 4 overlap involving mutable output. Read-only source/key ranges may overlap. Output overlap with either is rejected, including outside a selected subrange. A zero-length key may use a null pointer. Successful metadata output needs a live writable allocation of at least 32 bytes.

Keep source and query unchanged during the synchronous call and give metadata exclusive ownership. The [foreign-call contract](protocol.md#foreign-call-contract) applies. Scans and existing JSON recursion are bounded; no caller scratch allocation is required.

Strict Value admission is intentional. A serde-derived typed struct may skip unknown fields through IgnoredAny, whose admission can differ from Value. These public accessors do not implement that typed-envelope policy. A typed adapter needs its own admission before using appropriate internal span/key helpers. Match count supplies duplicate information but is not a complete typed-struct deserializer.

## Qualification and reproduction

An independent Python standard-library parser recovers exact byte spans and decoded keys. The test-only bridge invokes actual pinned Value accessors, canonicalizes selected spans with actual serde to verify selection semantics, and counts keys through serde's streaming map visitor. Canonicalization exists only in the test oracle; HIA returns raw spans.

The committed data/json_access_oracle.json corpus contains **507 mandatory controls** binding deterministic inputs, exact metadata, actual Rust observations, source/features and bridge/artifact hashes. Missing data or hash mismatch fails normal CI. Required comparisons are never skipped when Rust is absent. Golden generation invokes actual Rust without loading HIA.

The live suite passed **10 tests with zero skips in 12.443 seconds**: **60,449 actual Value access comparisons**, **1,399 selected-span canonicalizations**, **876 actual decoded-key counts**, all **1,112,064 Unicode scalar values** in literal/escaped-equivalent keys, **57,356 integer boundary/random controls**, 70,000 duplicate fields, 128 insufficient metadata capacities and 40 late-failure atomicity cases. It also covers range chaining, random objects/arrays, 64 foreign-buffer refusals and one-mebibyte limits. These are observed qualification results.

Run the normal suite:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_json_access_native.py --report /tmp/json-access-report.json
```

For live comparisons, create the pinned serde build using the [existing recipe](json_value.md#independent-executable-oracle-and-reproducible-ci), then link this separate bridge:

```sh
python3 -B hia/tests/build_json_access_oracle.py \
  --rustc /path/to/rustc \
  --serde-build /tmp/pipecat-serde-oracle-build \
  --output /tmp/pipecat-json-access-oracle-build

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_json_access_native.py \
  --oracle /tmp/pipecat-json-access-oracle-build/libjson_access_oracle.so \
  --require-oracle --report /tmp/json-access-live-report.json
```

The helper validates the base receipt, pins and compiler and records input rlib and new bridge/output hashes. It changes no previous oracle. Add --write-golden hia/tests/data/json_access_oracle.json with the live oracle configured only when deliberately regenerating expected records. Normal tests never rewrite them. Reports distinguish live Rust execution from mandatory golden comparisons.

