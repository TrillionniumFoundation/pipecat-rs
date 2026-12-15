# Native word timestamp punctuation merging

`text/word_timestamps` implements the complete transformation in the original
[`merge_punct_tokens`](../../rust/crates/pipecat-text/src/word_timestamp_utils.rs)
within the explicit bounded byte profile below. Its production closure contains
only HIA. The independent Rust library is used for qualification and is not a
production dependency.

## Behavior

Each input token has text and the raw 64-bit representation of a timestamp.
The module applies the original rules in token order:

1. A token containing an original-category letter or number starts a new word.
2. A token without either category is appended to the preceding word, if one
   exists. Such tokens before the first word are ignored.
3. Each completed concatenation is trimmed at both ends using Rust's
   `str::trim` whitespace predicate. Interior whitespace is preserved.
4. The timestamp is copied from the token that started that word. Appended
   punctuation and whitespace never replace it.

The original `has_alnum` first removes complete `<[^>]+>` markup **for the
classification decision only**. The emitted text retains the original markup.
Classification is local to each token; adjoining `<` and `a>` tokens are not
treated as a single tag for that decision. Empty `<>` and unmatched `<` are
retained during classification, as in the original regular expression.

The category lookup comes from the already qualified `text/alnum` module and
the original Unicode 15.0.0 category tables. This includes numeric categories
such as fractions and Roman numerals. The original Rust trim predicate removes
U+0009–U+000D, U+0020, U+0085, U+00A0, U+1680, U+2000–U+200A, U+2028–U+2029,
U+202F, U+205F, and U+3000. It preserves U+001C–U+001F, U+180E, U+200B,
U+2060, and U+FEFF. The native implementation reuses the existing whitespace
predicate and excludes the four information separators that were added for
Python-compatible text matching elsewhere.

Timestamps undergo no floating-point operation or numeric conversion. Positive
and negative zero, infinities, quiet and signaling NaNs, NaN signs and payloads,
subnormal values, and arbitrary other 64-bit patterns are copied unchanged.
The original witness records `f64::to_bits()` after the real Rust call.

For example, `[' hello', ', ', 'world', '! ']` produces `['hello,', 'world!']`,
using timestamps from `hello` and `world`. A markup-only token such as `<voice>`
is appended after an existing word, while `<voice>x</voice>` starts a new word
because the visible `x` remains after classification markup is removed.

## Borrowed ABI

All descriptor integers are little-endian. Every input row occupies 16 bytes:

| Offset | Type | Meaning |
| --- | --- | --- |
| 0 | `u32` | UTF-8 byte offset in the input pool |
| 4 | `u32` | UTF-8 byte length |
| 8 | `u64` | Timestamp bit pattern |

The descriptor buffer length must be an exact multiple of 16. Empty tokens are
valid. Rows may be unaligned, unordered, repeated, or partially overlapping.
Both spans in a partial overlap must separately encode complete valid UTF-8.
Only referenced spans are validated as UTF-8: unused pool bytes may contain
arbitrary data. An empty span can point at the end of the pool, but not beyond
it. All input bytes remain unchanged.

| Export | Logical parameters | Core success |
| --- | --- | --- |
| `pc_word_timestamps_size` | `rows: readbuf, pool: readbuf, metadata: mutbuf` | 0 |
| `pc_word_timestamps_write` | `rows: readbuf, pool: readbuf, out_rows: mutbuf, out_pool: mutbuf, metadata: mutbuf` | 0 |

Both calls publish the same 16-byte metadata record:

| Offset | `u32` value |
| --- | --- |
| 0 | Version, always 1 |
| 4 | Output word count |
| 8 | Required output descriptor bytes, count × 16 |
| 12 | Required output UTF-8 pool bytes |

`write` publishes descriptors of the same 16-byte form. Their offsets are
relative to the caller's `out_pool`, beginning at zero and covering consecutive
concatenated words without padding. No output references temporary storage or
the input pool. The caller can release input storage after a successful call.
Bytes after the required descriptor, string, and metadata prefixes remain
unchanged, including on oversized destination buffers.

The physical ABI represents each borrowed buffer as a pointer and a 64-bit
extent. Its result is a `u64`: foreign admission status occupies the high
32 bits and the Core result occupies the low 32 bits. Input read-only buffers
may alias each other. Every mutable extent must be disjoint from every other
nonempty extent, including unused destination tails. Adjacent ranges and
unaligned pointers are accepted. Null pointers are accepted only with zero
extent.

## Validation, limits, and atomic publication

Every borrowed extent retains the unchanged **1 MiB** foreign ABI ceiling.
Consequently, there can be at most 65,536 input or output descriptors. In
addition, the sum of the lengths of all referenced input spans must be at most
1 MiB, counting repetitions. This explicit work profile bounds total UTF-8,
classification, trimming, and copy work. It applies even when leading tokens
will be ignored or final trimming would make the output smaller. The original
Rust function has no such fixed byte ceiling; out-of-profile original successes
are retained as evidence and are not described as original errors.

Validation order is:

1. Foreign pointer/extent/alias admission.
2. Descriptor shape and bounds of **all** spans.
3. Aggregate referenced-byte profile.
4. UTF-8 validation of every referenced span, in row order.
5. Complete classification and output measurement.
6. Capacity checks for all destination prefixes.
7. Publication of words and, last, metadata.

The implementation performs no output write during validation or measurement.
Once publication begins, it only repeats pure deterministic scans and copies
already checked ranges; there are no allocations or fallible operations. All
outputs remain byte-for-byte unchanged on every Core or foreign admission
error. The caller must keep the borrowed inputs stable for the duration of a
call, as with the other borrowed HIA interfaces.

| Core result | Meaning |
| --- | --- |
| `0x80001301` | Descriptor length or string span is invalid |
| `0x80001302` | A referenced span is not valid UTF-8 |
| `0x80001303` | Sum of referenced span lengths exceeds 1 MiB |
| `0x80001304` | At least one destination is too short |

Foreign admission results are the unchanged high-word values: 1 oversized
extent, 2 nonempty null extent, 3 pointer-end overflow, and 4 mutable overlap.
No allocation error exists because the full production dependency closure
contains no allocation operation.

## Executed qualification

The independent transport is
[`word_timestamps_oracle.rs`](../tests/word_timestamps_oracle.rs). It constructs
`(String, f64::from_bits(bits))` inputs, directly calls the unchanged original
`pipecat_text::word_timestamp_utils::merge_punct_tokens`, and serializes the
returned strings and `to_bits()` values. It contains no substitute merge,
markup, category, or trim implementation.

[`word_timestamps_build_oracle.py`](../tests/word_timestamps_build_oracle.py)
builds the full original `pipecat-core` and `pipecat-text` crates with Rust
1.99.1 on Linux x86-64. It binds all 99 original source files, the bridge,
builder, and independent corpus. It validates every resolved dependency
against the original lock before a locked offline build, verifies unchanged
sources through execution, and binds the resulting shared library and
observations to a receipt. The workflow additionally binds source bytes to the
actual Git commit/tree and Actions run.

The 4,628-case corpus includes all original letter/number/punctuation table
range boundaries, complete and incomplete markup, per-token markup splits,
Rust/Python whitespace differences, numeric Unicode categories, exact timestamp
bits, deterministic mixed fragments, 65,536-token and 1 MiB boundaries, and
three explicit original successes outside the native byte profile. Expected
words are obtained only by executing the original Rust function.

The retained original run executed **9,256 original calls**, recording
**240,218 input tokens**, **85,268 output tokens**, **4,333,417 output UTF-8
bytes**, and **152 empty outputs**, with no input transport errors. The
observations digest is
`d45db34c0f7cfa51d2b1285dfd291ed840758015df5cca75fed0415168602ae4`.
Its sources are bound to commit
`8e40b5373306e6c2311f747d2cf55161b7471b08`, tree
`88ae9e1d8e1c8eb9d9e480a767ba0c1d68546468`.
The retained fixture SHA-256 is
`3da4eb1c0d4b36a5e9c72280ed768bce18a05debcc2f4155c45ef080b3b3b063`.

The complete fresh suite passed **9 tests in 16.703 seconds** after the
execution environment restarted. It checked all 4,628 retained cases and made
**9,258 fresh original calls**, including the additional overlapping-span
probe, alongside **9,978 native calls**. The earlier interrupted attempt was
discarded and does not contribute to those counts.
The independent retained-only run passed **9 tests in 13.952 seconds**, with
the same 9,978 native calls and no live Rust calls. Of the 4,628 primary cases,
**4,625** compare native outputs directly to the original words and timestamp
bits; the remaining three retain successful original outputs while verifying
the documented native limits: two referenced-byte profile errors and one
foreign descriptor-extent error.

The independent GitHub Actions run
[`49469176065`](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49469176065),
job `152284943228`, also completed successfully. Artifact `16847620063` was
independently checked against the same 103 source/Git blobs and all 13 artifact
members. Its complete input identities, observations, and execution counters
are equal to the ai395 result. The two host builds have separate binary and
fixture identities; the retained fixture here is the ai395 version:

| Original build | Shared-library SHA-256 | Fixture SHA-256 |
| --- | --- | --- |
| ai395 | `2213c3b4f60de203a3df8c05486de52855a6e8a9127233a1d1ec50aeb21f4dfa` | `3da4eb1c0d4b36a5e9c72280ed768bce18a05debcc2f4155c45ef080b3b3b063` |
| GitHub Actions | `2216dc90455eed9afc513894f77f3500873ab16ccd4ffff4d3a3e4c33618b025` | `02ea04eacd38c67198aa6f64342d97848875be0495eacdd8e1c1a89dcaf06999` |

Cross-host equality concerns the actual original observations, not equality
of the host-specific build receipts or shared-library bytes.

`test_word_timestamps_native.py` compares exact retained original strings and
bits and, when the original library is supplied, repeats the original calls.
Other gates check repeated and overlapping input spans, malformed bounds and
UTF-8, poison outside spans, unaligned pointers, every destination capacity,
foreign guards and read-only aliases, maximum repeated-span expansion,
timestamp bit preservation, generator determinism, and source/observation
mutation rejection. The allocation test uses a C test-only interposer that
refuses every `malloc`, `calloc`, and `realloc` during a native call. A positive
control confirms those refusals; 24 native paths issue zero allocation requests
and zero frees.

The actual locked native build contains **23 new functions**, **64 functions
in the complete closure**, and **8,950 assembled lines**, with at most **11
block parameters**. Compilation used the pinned **hosted** assembly frontend
under its unchanged 1 MiB source, 16,384-line, and 256-function admission
limits. The author additionally checks a 128-function and 16-block-parameter
structural ceiling. These counts and checks are not cold execution evidence:
**no cold compiler replay was performed for this module**. The emitted shared
object is 316,096 bytes. Its only undefined imports are `abort` and `memcpy`; the build
receipt confirms direct machine code with no C, Rust, LLVM, assembler, or
interpreter fallback.

To build and reproduce the tests:

```sh
python3 -B hia/text/generate_word_timestamps.py --hepta "$PIPECAT_HEPTA_ROOT" --check
python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
  --module text/word_timestamps --kind shared --output /new/native/tree --jobs 1
PIPECAT_HIA_BUILD_DIR=/new/native/tree \
PIPECAT_WORD_TIMESTAMPS_ORACLE=/verified/oracle/libword_timestamps_original.so \
  python3 -B -m unittest discover -s hia/tests -p test_word_timestamps_native.py -v
```

Omit `PIPECAT_WORD_TIMESTAMPS_ORACLE` to run against the source-bound retained
fixture alone. A missing or mismatched fixture is an error, and never selects
a Python behavioral substitute.
