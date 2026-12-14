# Native JSON string quoting and unquoting

`protocol/json_string.hia` converts strict UTF-8 bytes to a JSON string token
and decodes a JSON string token to UTF-8 bytes. It also decodes a token directly
from a byte range in the original borrowed input. The logic executes as direct
HIA machine code and composes the existing JSON grammar and UTF-8 modules.
The six public entries support exact sizing before mutation and preserve the
entire output on invalid input or insufficient capacity.

The serialization target is the default string formatter in
[serde_json 1.0.151](https://github.com/serde-rs/json/blob/de8500740cdcabffb9734f503e4889def823cf10/src/ser.rs),
particularly `format_escaped_str_contents`, `Formatter::write_char_escape`
and its byte escape table. Decoding is qualified against the actual upstream
`serde_json::from_slice::<String>` parser at that same pinned release. The
[JSON grammar documentation](json.md) describes the shared strict UTF-8 and
surrogate policy; [JSON Value admission](json_value.md) covers numeric ranges
separately.

## Interface and results

The native Linux x86-64 C ABI is shown below. These declarations describe
calls into the HIA-generated library; no generated C implementation is used.

```c
uint64_t pc_json_string_quote_len(const void *source, uint64_t source_len);
uint64_t pc_json_string_quote(const void *source, uint64_t source_len,
                              void *output, uint64_t output_len);

uint64_t pc_json_string_unquote_len(const void *source, uint64_t source_len);
uint64_t pc_json_string_unquote(const void *source, uint64_t source_len,
                                void *output, uint64_t output_len);

uint64_t pc_json_string_unquote_range_len(const void *source, uint64_t source_len,
                                          uint64_t start, uint64_t stop);
uint64_t pc_json_string_unquote_range(const void *source, uint64_t source_len,
                                      uint64_t start, uint64_t stop,
                                      void *output, uint64_t output_len);
```

Every result uses the shared borrowed-buffer ABI: high 32 bits are ABI status,
and low 32 bits are the Core result when ABI status is zero.

| Core result | Meaning |
| --- | --- |
| Byte length below `0x80000000` | Success; required size for a length entry, bytes written for a transform entry |
| `0x80000001` | Invalid UTF-8, invalid string token, invalid escape/surrogate or invalid range bounds |
| `0x80000002` | Output capacity is smaller than the complete result; transform entries only |

Quoting an empty input needs two bytes, `""`. Unquoting `""` succeeds with a
zero-byte result, including when the output pointer is null and its extent is
zero. No trailing NUL byte is appended. Decoded JSON escapes can produce NUL
and other control bytes; consumers must use the returned length.

On success, exactly the returned number of bytes is written and any remaining
output bytes are preserved. On invalid input or insufficient capacity, the
whole destination is preserved. Validation and sizing finish before any
output write. Input bytes and outside allocation canaries are checked for
mutation in the native tests.

### Quoting

The input consists of the string's UTF-8 content, without surrounding quotes.
The result includes surrounding double quotes and uses the default serde_json
escape spelling:

| Input character | Output inside the JSON quotes |
| --- | --- |
| Double quote | `\"` |
| Backslash | `\\` |
| Backspace, tab, line feed, form feed, carriage return | `\b`, `\t`, `\n`, `\f`, `\r` |
| Other bytes `0x00` through `0x1f` | `\u00xx`, with lowercase hex digits |
| Other valid UTF-8 bytes | Preserved |

Forward slash remains `/`. DEL, non-ASCII characters, combining sequences,
U+2028, U+2029 and U+FEFF are preserved as their original UTF-8 bytes. Unicode
normalization is not performed. Invalid UTF-8, including literal UTF-8
encodings of surrogate code points, is rejected before emission.

Examples, showing wire spelling:

| UTF-8 content | Quoted JSON token |
| --- | --- |
| `abc` | `"abc"` |
| `/` | `"/"` |
| A line-feed byte | `"\n"` |
| A zero byte | `"\u0000"` |
| `é中😀` | `"é中😀"` |

### Unquoting and borrowed ranges

Unquote entries consume one **exact string token**, including its opening and
closing quotes. Leading or trailing whitespace is outside the token and is
rejected by these entries. A general JSON document parser can obtain the
string's token span and pass it to the range API. This boundary is deliberately
more specific than `serde_json::from_slice::<String>`, which also accepts JSON
whitespace around its document; the test oracle applies the same token-boundary
check before invoking that real decoder.

The standard short escapes, escaped slash, four-digit Unicode escapes and
valid UTF-16 surrogate pairs are accepted. Hex digits may use either case.
An isolated high or low surrogate, invalid pairing, invalid escape selector,
bare control byte, trailing data or incomplete token is rejected. Valid
surrogate pairs produce their scalar's UTF-8 bytes, including all values from
U+10000 through U+10FFFF.

`pc_json_string_unquote_range` and its sizing entry consume exactly
`source[start:stop]`, where the interval is half open. Bounds must satisfy
`start <= stop <= source_len`. The token's quotes must be inside the interval.
Bytes outside it can be arbitrary, including invalid UTF-8. They are neither
parsed nor copied. The implementation loads original-buffer offsets directly;
no host slicing or intermediate string allocation is required.

For example, with a JSON token embedded inside a protobuf payload, the caller
can size and decode its span into caller-owned output while keeping the
original protobuf input borrowed throughout the call.

## Buffer and expansion limits

Each borrowed source or output extent is limited to **1,048,576 bytes**. ABI
status `1` means excessive extent, `2` a null pointer with nonzero extent,
`3` pointer-plus-extent overflow and `4` overlap involving mutable output.
Those checks occur before Core parsing. A selected small range still requires
the entire supplied source extent to be within the ABI limit. Overlap is
checked against the complete borrowed source, including bytes outside a
selected range. In-place unquoting is not part of this interface.

Quoting can expand each source byte to six bytes, plus two surrounding quotes.
The length query reports the exact required size, including results larger
than the external output extent limit. For instance, a one-mebibyte sequence
of zero bytes needs 6,291,458 output bytes. A transform with an allowed output
buffer then returns the capacity error atomically. The tests also cover an
exactly one-mebibyte quoted result and a one-mebibyte string token containing
surrogate-pair escapes. Unquoting never expands beyond its source token's
byte length.

The caller supplies live readable/writable allocations, keeps the source
unchanged for the synchronous call and grants the destination exclusive
ownership. See the [shared foreign-call contract](protocol.md#foreign-call-contract).
The implementation uses integer arithmetic, bounded byte loops and existing
validated string/UTF-8 helpers. It does not allocate a runtime string or call
a host JSON library.

## Qualification and reproduction

The normal test suite always reads
[`json_string_oracle.json`](../tests/data/json_string_oracle.json). Its
**1,591 records** contain actual pinned serde_json quote/unquote results,
including exact output bytes, invalid cases and the original source/feature
pins. The fixture is checked against its canonical case hash, the deterministic
input list and the test bridge hash. Missing data or a mismatch fails the
suite. No Rust installation or network is required for these mandatory golden
comparisons.

Python's strict UTF-8 encoder/decoder and `json` module provide additional
independent expected results. The native suite covers:

- All **1,112,064 Unicode scalar values** in raw UTF-8 and escaped JSON forms,
  including all **1,048,576 valid surrogate pairs**, in 217 bounded batches.
- Every single-byte input and every one-byte escape selector, plus all
  **2,048 unpaired surrogate escapes**.
- Default control-escape spelling, preserved non-ASCII text and equivalent
  escaped input spellings.
- **222 insufficient-capacity controls**, 12 exact-capacity controls and
  **27 late-invalid atomicity controls**.
- Random valid strings, random wire bytes, range bounds, null/alias/overflow
  ABI guards and one-mebibyte expansion boundaries.

The recorded live qualification passed **10 tests, zero skips**, in
**9.364 seconds**. It compared **13,665 native transformations** against the
actual pinned serde string formatter/decoder, exercised 13,665 corresponding
whole-input length queries and performed 3,417 additional range decodes with
3,417 range length queries. The committed golden records are also mandatory
in that run. These are observed qualification results; the module does not
claim a complete JSON object serializer.

From the repository root, run the ordinary CI-compatible suite with:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_json_string_native.py \
  --report /tmp/json-string-report.json
```

For live differential tests, first create the pinned serde oracle build using
[the existing reproducible recipe](json_value.md#independent-executable-oracle-and-reproducible-ci).
Then link the separate string bridge:

```sh
python3 -B hia/tests/build_json_string_oracle.py \
  --rustc /path/to/rustc \
  --serde-build /tmp/pipecat-serde-oracle-build \
  --output /tmp/pipecat-json-string-oracle-build

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_json_string_native.py \
  --oracle /tmp/pipecat-json-string-oracle-build/libjson_string_oracle.so \
  --require-oracle --report /tmp/json-string-live-oracle-report.json
```

The helper validates the existing serde build receipt and source/feature pins,
uses the same Rust compiler, and records the input rlib hashes plus the new
bridge and output hashes. It changes no existing oracle files. The live test
loader verifies the new receipt and artifact before execution. Rust and the
bridge are test infrastructure; they are not linked into the HIA product.

To deliberately regenerate expected records, add
`--write-golden hia/tests/data/json_string_oracle.json` to the string test
script with the live oracle configured. This mode invokes actual serde and
does not load HIA. Normal tests never rewrite expected data. Without a live
oracle, reports explicitly record that its runtime was not invoked while
still requiring all committed actual-parser comparisons.
