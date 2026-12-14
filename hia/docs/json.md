# Native JSON wire validation and token spans

`hia/protocol/json.hia` implements a complete-buffer JSON grammar validator
and a token scanner in typed HIA Core v8. The pinned direct backend emits
Linux x86-64 machine code. Application parsing runs in the generated library;
Python provides development builds, test calls and independent reference
decoding.

The module accepts JSON values, objects, arrays, strings, numbers, `true`,
`false` and `null`, with JSON whitespace and complete end-of-input checks.
The syntax reference is [RFC 8259](https://www.rfc-editor.org/rfc/rfc8259),
particularly its sections 2–7. The module's explicit resource, string and
numeric policies are defined below.

## Entry points and return values

```c
uint64_t pc_json_validate(const void *source, uint64_t source_len);
uint64_t pc_json_scan(const void *source, uint64_t source_len,
                      void *descriptors, uint64_t descriptors_len);
```

Both entries return a packed result. The high 32 bits hold the foreign-buffer
ABI status. When that status is zero, the low 32 bits hold either the token
count or a Core error. A valid document has at least one token; empty input
and whitespace-only input are invalid.

| Low 32 bits, when ABI status is zero | Meaning |
| --- | --- |
| `1` through the required token count | Success; exact count of value and object-key tokens |
| `0x80000001` | Invalid JSON, invalid UTF-8 or unpaired escaped surrogate |
| `0x80000002` | Insufficient descriptor capacity; only `pc_json_scan` returns this |
| `0x80000003` | More than 128 simultaneously open arrays/objects |

`pc_json_validate` reports the complete document's required token count
without a descriptor allocation. `pc_json_scan` reports the same count and
writes exactly `count * 32` bytes on success. It preserves the remaining
destination bytes.

Each borrowed range is limited to 1,048,576 bytes. ABI status `1` means an
excessive range, `2` a null pointer for a nonempty range, `3` an overflowing
pointer-plus-extent calculation, and `4` overlap involving mutable output.
These checks run before the JSON body. A zero-length range may have a null
pointer. The caller supplies live allocations of the stated sizes, keeps the
input unchanged during the synchronous call, and gives the output exclusive
ownership for that call. See the shared [foreign-call contract](protocol.md#foreign-call-contract).

## Token record format

The scanner emits a preorder sequence of fixed 32-byte records. Each field
is an unsigned 64-bit little-endian integer:

| Byte offset in a record | Field | Meaning |
| --- | --- | --- |
| `0` | `kind` | Token kind from the table below |
| `8` | `start` | Absolute byte offset in the original supplied source |
| `16` | `length` | Byte length of the complete original token |
| `24` | `parent` | Parent token index; `UINT64_MAX` for the root |

| Kind | Token |
| --- | --- |
| `1` | Object, including braces and its full original contents |
| `2` | Array, including brackets and its full original contents |
| `3` | String value, including its surrounding quotes |
| `4` | Number lexeme |
| `5` | `true` |
| `6` | `false` |
| `7` | `null` |
| `8` | Object key string, including quotes |

Each object key and each value receives its own record. An object's key and
value records both name that object as their parent. Children of an array name
the array. Whitespace and punctuation have no separate records. String spans
retain their original UTF-8 bytes and escape sequences; number spans retain
their original signs, digits and exponent spelling. The scanner does not
unescape strings or convert numbers.

For `{"a":[1,true],"a":null}`, the seven records are:

| Index | Kind | Start | Length | Parent |
| --- | --- | --- | --- | --- |
| `0` | Object | `0` | `23` | `UINT64_MAX` |
| `1` | Key | `1` | `3` | `0` |
| `2` | Array | `5` | `8` | `0` |
| `3` | Number | `6` | `1` | `2` |
| `4` | True | `8` | `4` | `2` |
| `5` | Key | `14` | `3` | `0` |
| `6` | Null | `18` | `4` | `0` |

Duplicate keys are syntactically accepted and retained in source order. The
consumer chooses its duplicate-key policy when converting descriptors to its
application model; scanning never silently discards an earlier occurrence.

## String and number policies

The entire wire must be valid UTF-8. Strings accept ordinary Unicode scalar
values and the JSON escape forms. A `\uXXXX` high surrogate must be followed
immediately by a second escape containing a low surrogate. An unpaired high
or low surrogate is rejected. This is the module's explicit scalar-string
policy; RFC 8259 section 8.2 discusses interoperability problems with unpaired
surrogates. Escaped control characters are accepted. Raw characters below
U+0020 inside strings are rejected. A leading BOM is rejected; a BOM inside a
string is preserved as string content.

Numbers are validated lexically: optional minus, the JSON integer grammar,
optional fraction with at least one digit, and optional exponent with at
least one digit after its optional sign. Leading plus, leading zeros, bare
decimal points, missing fraction/exponent digits, `NaN` and infinities are
rejected.

**Numeric conversion remains separate.** The native primitive profile has no
floating-point type. A syntactically valid number such as `1e309`, an exponent
with hundreds of digits, or an integer with thousands of digits can be
accepted and described without conversion. This does not establish
`serde_json` number-range equivalence, binary64 finiteness, integer range,
rounding, or a provider's schema constraints. Consumers must impose their
required numeric conversion and range rules.

## Bounds and output atomicity

The parser allows at most 128 simultaneously open containers. The root
container counts as one; a primitive inside 128 nested containers is allowed.
A 129th opening array or object returns the depth error. Strings and object
keys do not add to the container depth.

Validation first checks UTF-8, parses the whole document, enforces nesting and
counts every token. Scanning then checks the complete required destination
size before emitting descriptors. Consequently grammar, string, depth and
capacity failures leave the entire output unchanged. The second pass walks
the already validated document and fills container spans after their children.
Each pass advances through the source; it does not repeatedly reparse whole
subtrees to obtain container lengths.

The maximum descriptor range holds 32,768 records. A larger syntactically
valid document may pass `pc_json_validate` and return a larger count, while
`pc_json_scan` returns the capacity error for every permitted destination.
Applications can use the validator's count to make that decision explicitly.
The module is a complete-record parser and does not retain a partial network
record between calls.

## Build and qualification

```sh
export PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta
python3 -B hia/tools/build.py --module protocol/json \
  --output /tmp/pipecat-json-native
python3 -B hia/tests/test_json_native.py \
  --report /tmp/pipecat-json-native-test.json
```

The output directory must be new. The source pin and build receipts are
checked by the common [build/test path](protocol.md#reproduction).

The independent oracle uses the [Python JSON decoder](https://docs.python.org/3/library/json.html)
with `parse_int` and `parse_float` callbacks that retain number lexemes,
`parse_constant` rejection, and `object_pairs_hook` to preserve duplicate
keys. An additional tree check rejects unpaired surrogates and enforces the
same declared depth limit. Descriptor expectations use Python's scalar
decoder and a separate source-span walker, including UTF-8 byte offsets.

The native suite covers every escaped BMP code unit, all high- and low-
surrogate boundary members, every Unicode scalar as JSON string content,
raw byte/escape/control cases, lexical number combinations and extreme
lexemes, duplicate keys, all value kinds, malformed delimiters and late
errors, exact token and input limits, 128/129 nesting, deterministic random
documents and mutations, output canaries and foreign-buffer refusals. The
optional report retains the actual counts and source/compiler/artifact
identities.

This module supplies grammar admission and lossless token spans. Typed
deserialization, decoded-string storage, JSON serialization, numeric
conversion, provider semantics and live transport integration remain named
follow-on work; the existing Rust JSON routes are not changed by this module.
