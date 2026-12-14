# Default serde_json Number materialization in native HIA

`protocol/json_number.hia` materializes the number representation produced by
**serde_json 1.0.151, default std features**, with `float_roundtrip` and
`arbitrary_precision` disabled. It returns the unsigned, signed or floating
variant, its exact value bits, the binary64 conversion exposed by
`Number::as_f64`, and the integer-access availability flags and values.

The parser and conversion execute as direct HIA machine code. The module
composes the existing [Value admission](json_value.md) and frozen
[integer binary64 operations](float64_ops.md). It adds no compiler capability,
production Rust dependency, host decimal conversion, math callback or assembly.

The original parser is pinned at
[serde-rs/json de8500740cdcabffb9734f503e4889def823cf10](https://github.com/serde-rs/json/tree/de8500740cdcabffb9734f503e4889def823cf10).
The behavior follows its
[number parser and POW10 constants](https://github.com/serde-rs/json/blob/de8500740cdcabffb9734f503e4889def823cf10/src/de.rs)
and [Number accessors](https://github.com/serde-rs/json/blob/de8500740cdcabffb9734f503e4889def823cf10/src/number.rs).
These exact sources are compiled unchanged for the independent test oracle.

## Interface and output

```text
pc_json_number_parse(source:readbuf, metadata:mutbuf)->u32
pc_json_number_parse_range(source:readbuf, start:usize, stop:usize,
                           metadata:mutbuf)->u32
```

A buffer becomes a pointer plus a uint64 length in the foreign ABI. The range
entry treats `[start,stop)` as one complete logical JSON document and retains
offsets into the original source. Whitespace around a number is accepted.
Bytes outside the selected range may contain arbitrary values. The whole-source
entry supplies the complete source range.

Success writes exactly **64 bytes**, as eight little-endian unsigned 64-bit
words:

| Byte offset | Field | Meaning |
| --- | --- | --- |
| 0 | tag | 1 unsigned integer, 2 negative signed integer, 3 finite binary64 |
| 8 | stored_bits | Exact u64, i64 two's-complement bits, or IEEE binary64 bits |
| 16 | as_f64_bits | Exact binary64 bits from the selected Number representation |
| 24 | start | Absolute beginning of the numeric token, after leading whitespace |
| 32 | length | Numeric token byte length, excluding surrounding whitespace |
| 40 | flags | Bit 0: is_u64/as_u64 available; bit 1: is_i64/as_i64 available; bit 2: is_f64 |
| 48 | unsigned_value | as_u64 result when available, otherwise zero |
| 56 | signed_bits | as_i64 two's-complement result when available, otherwise zero |

The flags and tag must accompany the values. An unavailable integer and a
present integer zero both have zero in their value word. A stored positive
integer at or below i64::MAX sets both integer availability bits; its tag still
identifies the unsigned storage variant. Every successful Number has an
`as_f64` result, including integers whose conversion loses precision.

Callers can pass `as_f64_bits` directly to `numeric/float64_ops`. A floating
payload is an IEEE encoding, not an integer magnitude. This module does not
perform a saturating floating-to-integer cast: `1.0` remains a floating Number
whose stored integer accessors are unavailable.

| JSON spelling | Tag | Flags | Stored representation |
| --- | ---: | ---: | --- |
| `0` | 1 | 3 | unsigned zero |
| `-0` | 3 | 4 | negative binary64 zero |
| `1` | 1 | 3 | unsigned one |
| `-1` | 2 | 2 | signed negative one |
| `1.0`, `1e0` | 3 | 4 | binary64 one |
| `9223372036854775808` | 1 | 1 | exact unsigned 2^63 |
| `-9223372036854775808` | 2 | 2 | exact signed minimum |
| `18446744073709551615` | 1 | 1 | exact unsigned maximum |
| `18446744073709551616` | 3 | 4 | finite floating fallback |
| `-9223372036854775809` | 3 | 4 | finite floating fallback |
| `-0e999999999999999999999` | 3 | 4 | negative binary64 zero |

## Admission, failure atomicity and bounds

Every public entry first admits the **entire selected range** using the existing
default-Value validator. Malformed suffixes, invalid UTF-8, unpaired escaped
surrogates, numeric overflow anywhere in a container, or the depth boundary
cannot be bypassed by requesting a number. A valid non-number document then
returns the type status. The selected range must contain exactly one complete
document; a numeric prefix of a larger unselected token is not inferred.

The external uint64 return packs ABI status in its high 32 bits and Core status
in its low 32 bits. When ABI status is zero:

| Core result | Meaning |
| --- | --- |
| 0 | Success; all 64 metadata bytes were written |
| 0x80000001 | Invalid range bounds, syntax, UTF-8 or surrogate |
| 0x80000002 | Output capacity below 64 bytes |
| 0x80000003 | More than 127 simultaneously open arrays/objects |
| 0x80000004 | Number exceeds the selected default parser's finite range |
| 0x80000006 | The valid selected document is not a number |

Admission and type checks precede the metadata-capacity check. Every failure
preserves the complete destination and source. Successful calls preserve the
destination tail after byte 63. Detailed serde error messages, line/column
positions and the ordering of competing errors in a multiply invalid document
are outside this interface.

Source and destination extents are each limited to 1,048,576 bytes by the common
foreign wrapper. ABI statuses are 1 excessive extent, 2 null with nonzero extent,
3 pointer-plus-length overflow, and 4 overlap involving the mutable destination.
Overlap is checked against the entire supplied source extent, including bytes
outside a selected range. A null zero-length destination reaches the Core
capacity check; a null zero-length source is invalid JSON. Live allocations and
exclusive destination ownership remain caller obligations under the
[shared foreign-call contract](protocol.md#foreign-call-contract).

Spans returned by [JSON access](json_access.md) can be supplied directly to the
range entry without a host slice or copy. In a composed HIA caller the numeric
representation can be used immediately or retained in the caller's own record.
This module does not create a heap-resident Value tree, normalize a JSON
document, format a floating number or implement every typed serde deserializer.

## Exact default conversion sequence

Default serde_json first appends integer digits into a u64 significand. If the
next digit would overflow, it retains the existing significand, counts that
digit and all remaining integer digits in a decimal exponent, and selects the
floating representation. Fractional accumulation then starts with the retained
significand and appends digits while they fit. Each appended fraction digit
decrements the exponent. The first overflowing fraction digit and all later
fraction digits are ignored. The fractional restart after a discarded integer
tail is preserved.

An explicit exponent is accumulated with the original i32 magnitude bound.
An overflowing positive exponent with a nonzero significand fails; an
overflowing negative exponent or a zero significand produces signed floating
zero. A representable explicit exponent combines with the accumulated scale
using the same saturating i32 addition/subtraction as the original source.

The resulting u64 significand is converted to nearest-even binary64. The native
module then executes the original sequence of rounded floating operations:

- An exponent from 0 through 308 multiplies by the binary64 constant POW10[e].
- An exponent from -308 through -1 divides by POW10[-e].
- More negative exponents repeatedly divide by the binary64 constant 1e308
  and add 308 to the exponent, stopping when the rounded value becomes zero
  or the remaining exponent fits the table.
- A positive exponent beyond the table rejects a nonzero value; a zero
  significand remains zero. The sign is applied to the final result.

Each operation uses the frozen HIA binary64 arithmetic. The 309 powers are
embedded as integer bit-pattern constants in a bounded native decision tree.
Their values are obtained by exact integer nearest-even rounding of 10^e,
and all 309 are qualified against the actual pinned serde parser. They are
static constants equivalent to the original POW10 data, not runtime host
lookups or successive rounded powers.

The conversion reproduces this sequence, including its intermediate rounding
and significand truncation. It does not promise correctly rounded conversion
of the whole original decimal lexeme. For example, the actual default parser
produces `0xb78e406e0de1e3ca` for `-434090309.0e-49`; the whole-decimal
nearest conversion used by the Python control produces
`0xb78e406e0de1e3cb`. The fixture and live Rust comparisons preserve the
default parser's result. Similarly, this profile rejects
`1.7976931348623158e308`, whose whole-decimal nearest conversion is finite.

For integer spellings, positive values that fit u64 remain exact unsigned
Numbers. Negative nonzero magnitudes through 2^63 remain exact signed Numbers.
Negative zero and larger negative magnitudes use the original floating fallback.
A decimal point or exponent always selects the floating representation,
including numerically integral values and zeros.

Work is linear in the selected input length plus the existing bounded
admission scan. Each floating operation has fixed precision and bounded loops.
The at-most-u64 starting significand means very negative exponents underflow
after at most two reductions by 1e308, followed by the table step if reached.
The implementation allocates no production heap and imports no numeric helper
from the host.

## Qualification and reproducible controls

The test-only Rust bridge invokes the actual pinned
`serde_json::from_slice::<Value>`, reads the resulting Number's public
accessors and returns their exact bits. It does not implement a substitute
decimal parser. A separate builder links it against the original unchanged
crates built by `build_serde_json_oracle.py` and records the source/features,
input rlib hashes, bridge and builder hashes, compiler identity and output hash.

The committed `hia/tests/data/json_number_oracle.json` contains **3,799
mandatory actual-parser controls**, including all 309 positive powers,
subnormal and double-rounding cases, integer boundaries, long significands,
fractional restart, exponent saturation, invalid/type cases and borrowed
ranges. Default CI validates the exact deterministic inputs, corpus hash,
source profile and bridge/builder provenance before executing every control.
It never updates expected results during testing.

Nine tests passed with zero skips in both qualification modes:

| Run | Native materializations | Live original comparisons | ABI guard controls |
| --- | ---: | ---: | ---: |
| Default mandatory controls | 58,350 | Committed 3,799 observations plus independent host/source-profile controls | 10 |
| Required live Rust oracle | 58,350 | 58,350 | 10 |

The default run completed in 13.838 seconds; the required live run completed
in 7.807 seconds under the observed shared-executor load. The live suite checks
the real compiled Rust parser for every materialization, including failures
and capacity checks. It also checks canaries, source immutability, complete
failure atomicity and untouched output tails.

Cases include 24,000 signed/unsigned random integer spellings, power-of-two
boundary neighbors, 20,000 random longer numeric strings and protocol spans,
7,600 underflow controls, all output capacities below 64, the 127/128-container
boundary, maximum one-mebibyte inputs and invalid suffixes. The independent
default control uses Python's JSON grammar and a source-profile model with
host binary64 operations; the live parser and committed observations prevent
that model from serving as its own sole oracle.

The production object imports only `abort`, the compiler's checked-operation
trap hook. Direct-machine-code claims remain true and C/Rust/LLVM codegen,
assembly and fallback claims remain false. The compiler also exports scalar
implementation helpers; `_pc_jn_*` and inherited private helpers are not
supported arbitrary-input APIs.

From the repository root:

```sh
python3 -I -B hia/tools/build.py \
  --hepta /path/to/pinned/Hepta --module protocol/json_number \
  --output /tmp/pipecat-json-number-build --jobs 1

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-json-number-build \
  python3 -B hia/tests/test_json_number_native.py \
  --report /tmp/pipecat-json-number-default.json -v
```

For independent live qualification, first build the pinned upstream crates
using the existing [serde oracle recipe](json_value.md#independent-executable-oracle-and-reproducible-ci),
then link the new bridge with the same Rust compiler:

```sh
python3 -B hia/tests/build_json_number_oracle.py \
  --rustc /path/to/rustc \
  --serde-build /tmp/pipecat-serde-oracle-build \
  --output /tmp/pipecat-json-number-oracle

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-json-number-build \
  python3 -B hia/tests/test_json_number_native.py \
  --oracle /tmp/pipecat-json-number-oracle/libjson_number_oracle.so \
  --require-oracle --report /tmp/pipecat-json-number-live.json -v
```

The `--require-oracle` mode fails if the artifact, hashes, profile or required
hardware rounding/subnormal environment do not match. Explicit
`--write-golden PATH --oracle PATH` regenerates controls using actual Rust
without loading HIA; it is a separate reviewed maintenance operation.

Ordinary CI has no new Rust or network requirement. The live recipe additionally
needs the pinned upstream source checkouts, a Rust compiler with its standard
library and a linker. This qualification used Rust 1.98.0 and the unchanged
default serde_json source/features; it assumes normal nearest-even upstream
floating execution with gradual underflow.

The qualified direct HIA library SHA-256 is
`34999577b4f033641d6bda52ade115c106c8ac7f0501d0483d54f8758c585cac`.
The module receipt binds every transitive HIA source and ABI, including the
frozen numeric implementation, and execution reports bind that same library.
Observed results qualify this bounded Number materialization contract; they
do not establish full Value-tree storage or whole-language correctness.

