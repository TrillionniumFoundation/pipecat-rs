# Literal text tools in native HIA

`text/literal` implements the independent literal operations from
`rust/crates/pipecat-text/src/string.rs`:

| Original function | Native entry point |
| --- | --- |
| `longest_trailing_partial_match` | `pc_text_longest_partial` |
| `parse_start_end_tags` | `pc_text_parse_tags` |
| `concatenate_aggregated_text` | `pc_text_concat_parts` |
| `is_sentence_ending` | `pc_text_is_sentence_ending` |

The production parsing, matching, Unicode whitespace decisions, concatenation,
validation, and publication are HIA. The module composes the existing HIA
`text/markup` and `protocol/utf8` dependencies for Unicode scalar decoding,
character indexing, and UTF-8 validation. It does not call a hosted string
implementation. `generate_literal.py` is a reproducible assembly authoring tool;
its typed algorithm and SSA emitter run only when regenerating the committed
HIA source and ABI.

This is a bounded implementation of these four functions. SentenceX
segmentation, `match_endofsentence`, regular-expression sentence heuristics,
and `resolve_sentence_tokenizer_language` remain **OPEN**. This module does
not establish complete replacement of `pipecat-text` or the whole project.

## Foreign interface and profile

Every borrowed buffer uses the repository's `(pointer, uint64_length)` ABI.
Each individual logical extent is at most **1,048,576 bytes**. Readonly buffers
may overlap. Every nonempty mutable range must be disjoint from every other
nonempty range, including unused tails of readonly inputs and other mutable
buffers. The wrapper rejects excessive extents, null nonempty pointers,
address arithmetic overflow, and mutable overlap before entering HIA.

The readonly pool contains referenced UTF-8 strings. Records contain unsigned
32-bit little-endian byte offsets and byte lengths into that pool:

| Record family | Size | Fields in order |
| --- | ---: | --- |
| Candidates | 8 bytes | `offset, length` |
| Start/end tags | 16 bytes | `start_offset, start_length, end_offset, end_length` |
| Concatenation parts | 12 bytes | `offset, length, includes_inter_part_spaces` |

There are at most **128 records** per call. The record buffer must contain an
exact number of records; its extent determines the count. The part flag must
be exactly 0 or 1, including on empty parts. Each candidate and each tag
delimiter is at most **256 UTF-8 bytes**; zero-length strings are supported.
A part may occupy the full 1 MiB pool. Concatenation's complete intermediate
string, including inserted spaces **before trimming**, must fit within 1 MiB.
These are explicit supported-profile limits, not limits of the original Rust
functions.

The full source text and **every referenced string** are validated before
any output or work buffer changes. An invalid later record is rejected even
if the original parsing order would have returned before reaching it. Unused
pool bytes are not interpreted and may contain arbitrary bytes. References
may overlap or repeat; each selected byte range must independently be valid
UTF-8. A zero-length reference may point anywhere within the pool, including
its end. No Unicode normalization occurs.

Borrowed entry points return a `uint64`: the upper 32 bits contain the ABI
status and the lower 32 bits contain the HIA result. An ABI status of zero
means the lower result is available. Successful lengths are below `0x80000000`;
the following lower-word values are errors:

| Value | Meaning |
| --- | --- |
| `0x80000001` | Invalid UTF-8 in source or a selected range |
| `0x80000002` | Invalid record extent or part flag |
| `0x80000003` | Selected range extends outside the pool |
| `0x80000004` | Record, delimiter, candidate, or intermediate-size profile exceeded |
| `0x80000005` | Insufficient output or tag work capacity |
| `0x80000006` | Active tag index is outside the tag list |
| `0x80000007` | Invalid Unicode scalar passed to the scalar punctuation entry point |

All errors leave **all mutable buffers unchanged**. Invalid UTF-8 and malformed
records are ABI-domain validation extensions: the corresponding invalid
inputs cannot be passed to the original typed Rust functions. A bad active
tag index, which could panic in the original function, is rejected explicitly.

## Longest trailing proper prefix

```text
pc_text_longest_partial(source: readbuf, pool: readbuf, candidates: readbuf) -> u32
```

Success returns a **Unicode scalar count**, not a byte count. Only nonempty
proper prefixes of each candidate qualify. Empty and single-scalar candidates
therefore contribute zero. A complete candidate match does not qualify as
that full candidate, but a shorter proper prefix may still match the suffix:
text `aaa` with candidate `aaa` returns 2; text `aaa` with candidate `aaaa`
returns 3. Combining marks count as separate scalars, matching Rust `chars()`.

The matcher checks validated candidate scalar boundaries and compares bytes
against the source suffix. It does not allocate or mutate an output buffer.
Under the record/pattern profile, the candidate prefix comparisons require at
most 4,177,920 byte comparisons in addition to validation and scalar traversal.

## Ordered tag state

```text
pc_text_parse_tags(source: readbuf, pool: readbuf, tags: readbuf,
                   current_tag: u32, current_index: u64,
                   work: mutbuf, output: mutbuf) -> u32
```

`current_tag == 0xffffffff` represents `None`; otherwise it is a zero-based
record index. `current_index` is a character index and can hold the full u64
range. The scan begins at the corresponding source scalar boundary, clamped
to the source end. The old index is preserved on the branches where the Rust
function preserves it, including an old index beyond the source length.

The work buffer needs **1,024 bytes**, and output needs **16 bytes**, on every
call, including empty tag lists. Success returns zero and publishes:

| Output byte offset | Type | Value |
| --- | --- | --- |
| 0 | u32 LE | Active tag index, or `0xffffffff` for `None` |
| 4 | u32 LE | Zero, reserved |
| 8 | u64 LE | Character index |

The exact original ordered behavior is retained:

- An active tag is cleared as soon as its end delimiter occurs in the scan;
  the new index is the source's total scalar count. Its start delimiter is
  irrelevant on this branch. If the end does not occur, both state fields are
  preserved.
- With no active tag, records are considered in their given order. If the
  first considered record has zero starts and zero ends, return immediately
  with no tag and the old index, even if a later tag occurs in the text.
- More starts than ends activates that record and advances the index to the
  total scalar count. Equal nonzero counts clear the tag and advance the index.
  Only `starts < ends` proceeds to the next record.
- An empty pattern matches once at every scalar boundary: `scan.chars().count()
  + 1`, including one match in an empty scan. Nonempty matches do not overlap.

Nonempty occurrence counting uses HIA Knuth–Morris–Pratt matching. After each
complete match it resets the matched prefix to zero to preserve Rust's
nonoverlapping `str::matches` behavior. The work buffer holds at most 256
little-endian u32 prefix lengths. It need not be initialized. On success its
used prefix may change; unused bytes and everything after byte 1023 remain
unchanged. Output bytes after byte 15 remain unchanged. All validation and
capacity checks occur before constructing any prefix table, so rejection
preserves both output and work.

For a source scan of `n` bytes and `k` considered tag records, matching is
linear in `2*k*n` plus delimiter lengths. The profile bounds `k` by 128;
repeated-prefix patterns do not introduce a pattern-length multiplier in the
source scan. Callers own the published state between calls; the implementation
has no global decoder state.

## Concatenation and Rust whitespace

```text
pc_text_concat_parts(pool: readbuf, parts: readbuf, output: mutbuf) -> u32
```

Success returns the exact UTF-8 byte length written. There is no terminator,
header, or mutable scratch buffer. Output tail bytes remain unchanged. A
trimmed-empty result succeeds with a zero-length output buffer.

Empty parts are skipped entirely and do not change the remembered spacing
flag. Between nonempty parts:

- Equal flags of `false` insert an ASCII space, even if the adjacent text
  already contains whitespace.
- Equal flags of `true` insert nothing.
- Different flags insert a space only when neither adjacent character is
  Rust whitespace.

The complete result then receives the original `str::trim()` behavior. The
HIA whitespace predicate matches Rust `char::is_whitespace`: U+0009–000D,
U+0020, U+0085, U+00A0, U+1680, U+2000–200A, U+2028–2029, U+202F, U+205F,
and U+3000. In particular **U+001C–001F are not whitespace here**. The existing
markup module accepts those additional controls, so its whitespace predicate
is deliberately not used for this operation. U+180E, U+200B, and U+FEFF also
remain ordinary text.

A sizing pass computes inserted spaces, the intermediate-size budget, and
the first and last non-whitespace scalar boundaries without modifying output.
Only after full validation and final capacity checks does a second HIA pass
copy the selected ranges and spaces into output. No partially concatenated
result is exposed on an error. A result whose intermediate string exceeds
1 MiB is rejected even if trimming would reduce its final size to zero.

## Sentence punctuation predicate

```text
pc_text_is_sentence_ending(codepoint: u32) -> u32
```

This scalar entry point returns 0 or 1 for a valid Unicode scalar. Surrogates
and values above U+10FFFF return `0x80000007`. It reproduces membership in the
original `SENTENCE_ENDING_PUNCTUATION` constant. It does not perform sentence
segmentation or infer sentence boundaries from surrounding text.

## Original-source qualification

`build_literal_oracle.py` compiles two **unchanged byte spans** of the checked-in
Rust source: the punctuation constant and predicate, and the complete suffix
from `char_to_byte` through the literal functions, tag type, and concatenation
struct. The test-only Rust adapter converts pool records into the original
Rust parameter types and serializes the results. It does not implement a
second version of matching, tag transitions, or concatenation.

The receipt binds the whole original source, both exact extracted ranges and
their byte offsets, adapter, builder, compiler version and hash, and compiled
oracle artifact. The fixture also binds its input recipe and producer hashes.
Rust **1.98.0** is the qualification compiler. The retained Unicode whitespace
table comes from exhaustive queries to that compiler's `char::is_whitespace`;
the punctuation table comes from exhaustive calls to the original predicate.
Neither the oracle nor Python is a production dependency.

The frozen native qualification completed **13 tests, zero skipped**, in
1.630 seconds, against a direct HIA shared library:

| Evidence | Coverage |
| --- | ---: |
| Longest-prefix calls paired with original Rust | 2,216 |
| Ordered-tag calls paired with original Rust | 9,731 |
| Concatenation calls paired with original Rust | 3,175 |
| Stateful prefix-feed calls paired with original Rust | 132 across 25 sequences |
| Total original-function data calls | 15,254 |
| Sentence-punctuation scalar comparisons | All 1,112,064 valid scalars, plus 6 invalid inputs |
| Additional native checks | UTF-8/ranges, late invalid records, flags, limits, atomic retry, canaries, aliases, 1 MiB inputs |

The corpus contains empty patterns, nonoverlapping repeated patterns,
multibyte and combining characters, NULs, out-of-range character indices,
ordered early returns, all spacing-flag combinations, ignored empty parts,
and every Rust whitespace codepoint plus nearby non-whitespace controls.
Boundary tests cover 128 records, 256-byte patterns, a full 1 MiB source and
output, duplicated part references, exact intermediate-size overflow, and
long repeated-prefix search inputs. Guards exercise invalid extents, null and
wrapping pointers, mutable overlap, readonly aliasing, unaligned buffers,
unchanged rejected outputs/work, and preserved canaries. Generator
reproduction is an executable test.

Reproduce qualification from the repository root:

```sh
python3 -I -B hia/text/generate_literal.py --check
python3 -I -B hia/tools/build.py --hepta /path/to/pinned/Hepta \
  --module text/literal --kind shared --output /tmp/literal-native --jobs 1
python3 -I -B hia/tests/build_literal_oracle.py --rustc /path/to/rustc-1.98.0 \
  --output /tmp/literal-original
PIPECAT_HIA_BUILD_DIR=/tmp/literal-native \
PIPECAT_LITERAL_ORACLE=/tmp/literal-original/libliteral_oracle.so \
  python3 -B -m unittest discover -s hia/tests -p test_literal_native.py -v
```

Build output directories must be new. Without `PIPECAT_LITERAL_ORACLE`, the
same tests execute native HIA against the source-bound retained fixture;
there is no silent substitute for native execution. Regenerate retained
observations explicitly with `generate_literal_original.py --oracle ...
--output hia/tests/data/literal_original.json` after rebuilding the oracle.
The local execution receipt `literal-execution-v1.json` records the command,
build, original-oracle path, exit code, timing, and full test output.
