# Native alphanumeric matching utilities

`text/alnum.hia` implements every text and cursor operation in the original `rust/crates/pipecat-text/src/alnum_utils.rs` within a 1 MiB borrowed-buffer profile. Classification, folding decisions, UTF-8 traversal/encoding, markup traversal, cursor advancement and output mutation execute in HIA machine code.

The module prepares the shared semantics needed by WordCompletion and TextSegmentMap. It does not replace those stateful owners or claim completion of the entire text crate.

## Source semantics and Unicode provenance

The original combines three distinct databases. Keeping their versions separate is necessary to reproduce its behavior.

| Purpose | Actual original source | Version |
| --- | --- | --- |
| Letter, number, punctuation and Mn classification | `pipecat-text/src/unicode_categories.rs` | Unicode 15.0.0 |
| Per-scalar lowercase mapping | Pinned Rust 1.98.0 `char::to_lowercase` | Unicode 17.0.0 |
| Canonical decomposition | Locked `unicode-normalization` 0.1.25 | Unicode 17.0.0 |

Existing `turns/wake_unicode` implements Unicode 16 regex word classes and simple case equivalence. Those predicates and mappings differ from this source contract, so it is not imported. The module reuses the already qualified UTF-8 and complete-markup helpers from `text/markup`, including its Python-compatible whitespace predicate.

The original accented-letter rule is applied separately to each input scalar. It obtains that scalar's NFD sequence; only when the sequence has a second scalar and that second scalar is Mn according to the original Unicode 15 table does it lowercase the first decomposed scalar. Otherwise it lowercases the original scalar. It never performs whole-string accent removal or compatibility normalization.

| Input / operation | Preserved behavior |
| --- | --- |
| Precomposed `é`, matching fold | `e` |
| `e` followed by U+0301, matching fold | Both scalars remain |
| Hangul syllables and their decomposed Jamo spellings | Remain distinct |
| CJK compatibility ideographs with singleton canonical decompositions | Original scalar remains unless its own lowercase changes it |
| Roman numeral `Ⅰ`, matching fold | `Ⅰ` remains because it is a number |
| Roman numeral `Ⅰ`, alnum-only fold | Lowercase numeral `ⅰ` |
| Modifier apostrophe U+02BC, matching fold | ASCII apostrophe |
| Modifier apostrophe U+02BC, alnum-only fold | U+02BC remains because it is a letter and this operation does not apply typography folding |

Typography folding replaces only U+2018/U+2019/U+02BC with ASCII apostrophe, U+201C/U+201D with ASCII quotation mark, and U+2013/U+2014 with ASCII hyphen.

`strip_trailing_punctuation` removes only a trailing run of original Unicode P-category scalars. Whitespace, symbols, letters and numbers stop the trim. In particular, `hello!? ` keeps its punctuation because its final scalar is a space.

`alnum_only` and `has_alnum` first remove complete spans matching the original `<[^>]+>` pattern. Tag contents between an opening and closing tag remain text: `<x>word</x>` becomes `word`. Empty `<>` and incomplete `<word` are not complete markup spans. Filtering then uses exactly Letter or Number from the original table.

## Public ABI

Every borrowed range is at most 1 MiB. Mutable ranges must be disjoint from nonempty input ranges. Unaligned addresses are accepted. Ordinary borrowed exports return a u64 with owner status in the high 32 bits and the Core result in the low 32 bits.

| Native export | Parameters after range expansion | Core success result |
| --- | --- | --- |
| `pc_text_strip_trailing_punctuation` | `source:readbuf, output:mutbuf` | Output byte count |
| `pc_text_fold_typography` | `source:readbuf, output:mutbuf` | Output byte count |
| `pc_text_fold_for_matching` | `source:readbuf, output:mutbuf` | Output byte count |
| `pc_text_alnum_only` | `source:readbuf, output:mutbuf` | Output byte count |
| `pc_text_has_alnum` | `source:readbuf` | 0 or 1 |
| `pc_text_advance_by_chars` | `source:readbuf, start:u64, amount:u64, output:mutbuf` | 0; writes one little-endian u64 position |
| `pc_text_advance_by_alnums` | Same cursor parameters | 0; writes one little-endian u64 position |

Each borrowed range expands to `(pointer, length)` in the foreign ABI. Cursor output requires eight bytes. A separate output record preserves the original unrestricted `usize` start value without colliding with the borrowed ABI status word.

Additional scalar exports support native composition and complete-domain qualification:

| Export | Contract |
| --- | --- |
| `pc_text_alnum_unicode_version() -> u32` | 150000, encoding original public category version 15.0.0 as `major*10000 + minor*100 + patch` |
| `pc_text_alnum_class(cp:u32) -> u32` | Flags: Letter 1, Number 2, Punctuation 4, Python whitespace 8; invalid scalar returns `0x80000001` |
| `pc_text_alnum_fold_scalar(cp:u32, mode:u32) -> u32` | Mode 0 typography, 1 matching, 2 alnum-only; returns the output scalar, or `0xffffffff` for a filtered-out scalar |

The actual original's complete 1,112,064-scalar enumeration establishes that each of these single-scalar folds produces at most one scalar for the pinned databases. The original-oracle bridge explicitly rejects a larger result instead of truncating it. Invalid scalar values and modes are rejected by the public scalar export.

| Core low word | Meaning |
| --- | --- |
| `0x80000001` | Invalid UTF-8, or invalid scalar for scalar exports |
| `0x80000002` | Insufficient output capacity |
| `0x80000003` | Folded output exceeds the 1 MiB output profile |
| `0x80000004` | Unsupported scalar-fold mode |

The high owner-status word uses the existing 1/2/3/4 statuses for excessive range extent, nonempty null range, address wrap and mutable overlap. Owner validation precedes Core execution. Core functions validate the entire input UTF-8 before reporting output capacity errors.

## Cursor details

Inputs and results count Unicode scalar values, not UTF-8 bytes or grapheme clusters. The original cursor behavior is preserved:

- An input start beyond the scalar count returns that original start, including `u64::MAX`; it is not clamped.
- The main loop does not run for amount zero. The alnum cursor still performs its following cleanup.
- Encountering `<` while counting skips through the first subsequent `>`, including both delimiters, without counting the skipped scalars. Empty `<>` is skipped by cursors even though it is not a complete markup span for filtering.
- An unmatched `<` advances over that one scalar without incrementing the count.
- The alnum cursor counts only original Letter/Number scalars. Its final cleanup consumes following non-alnum, nonwhitespace scalars until whitespace, an alnum scalar, `<`, or the end.
- Python whitespace includes U+001C through U+001F in addition to Rust's whitespace set. The complete original classification contains 29 whitespace scalars.

After one scan proves there is no remaining `>`, the HIA cursor remembers that fact for the rest of the immutable input. This removes the original's repeated suffix scans for a run of unmatched `<` while preserving every returned position. Traversal is linear in input bytes, with bounded decision-tree work per scalar.

## Atomicity and resource bounds

Text transforms validate UTF-8 and make a counting pass before emitting any bytes. An oversized result or short output returns without modifying output. Punctuation trimming computes the retained byte prefix before copying. Cursor entries check the eight-byte output capacity before computing and publishing the position. No caller scratch or persistent state is required.

On success only the returned byte prefix, or the cursor's eight-byte record, is written. Unused tails, source bytes and external canaries remain unchanged. All UTF-8, profile, capacity and borrowed-owner refusals preserve the entire mutable range. Empty transforms return zero and leave output unchanged.

The profile accepts at most 1 MiB per range, including source and output. Some folds can increase UTF-8 byte length: repeated U+023A becomes U+2C65, increasing two bytes to three. A result exceeding the profile is rejected before output mutation.

## Compact native tables and compiler limits

`text/data/alnum_unicode.json` records the exact original's 1,950 changed alnum-scalar mappings, complete-domain digest, source hashes, compiler identity and locked dependency identities. It is an author-time input. The runtime does not read this JSON, ask the host to classify text, or accept a host-authored trusted table.

`generate_alnum.py` packs original Letter/Number/Punctuation classification into two-bit values for 32 scalars per u64. It emits balanced HIA decision trees with shared constant leaves. Fold mappings are grouped losslessly as constant or affine output runs, with stride one or two, and then emitted as native decisions and integer operations.

The recorded implementation contains **22 module functions and 7,722 source lines**. Its complete dependency closure contains **41 functions and at most 8,338 lines** using a conservative count that includes dependency headers. This remains within the unchanged **128-function / 16,384-line** compiler limits. The generator rejects a closure that exceeds either limit.

| Table | Lossless shape |
| --- | --- |
| Classification | 685 segments, 376 shared constant leaves |
| Scalar fold | 411 mapping groups, 601 segments, 228 shared transformation leaves |

## Actual-original qualification

`build_alnum_oracle.py` copies complete original `alnum_utils.rs`, `markup_utils.rs` and `unicode_categories.rs` byte for byte. It compiles them with Rust 1.98.0 and the original lock's exact regex, normalization and transitive dependencies. Every resolved registry version and checksum is checked against `rust/Cargo.lock`. The bridge provides bounded C transport and result serialization; the original functions produce all reference results.

The original artifact is bound to source, adapter, builder, compiler, dependency and artifact hashes. `generate_alnum_original.py` records the immutable controls and reproduces the Unicode asset directly from the actual original. The full valid-scalar record digest is:

`080e261f189ccdcd9a7388ebc38df361b78b5cd80f8011bcf54fab62c5fdd71a`

Recorded live qualification on the pinned Linux x86-64 host passed **10/10 tests, 0 skips**, in **3.400 seconds**:

- All **1,112,064 valid Unicode scalars**, four fields each: original categories/whitespace, matching fold, alnum-only fold and typography fold. All fields matched; 68 live original scalar blocks executed.
- A second complete Unicode traversal through actual UTF-8 text buffers: **543 batches**, each running punctuation trim, typography fold, matching fold, alnum-only and has-alnum. The live results and retained per-operation digests matched exactly.
- **217 combined strings and 12,376 cursor input pairs**, including arbitrary scalar positions, zero amounts, starts beyond the end, `u64::MAX`, typography, composed/decomposed forms, numbers, whitespace and complete/incomplete/nested markup.
- UTF-8 errors, exact and short capacities, retry, owner refusals, unaligned buffers, immutable sources, output tails/canaries, actual 1 MiB inputs/outputs and output expansion rejection.
- A native 1 MiB unmatched-angle cursor stress case. The equivalent original behavior is compared at 512 openers in the retained corpus; the quadratic original is not executed at the stress-case size.

The native gate executed **29,157 text/cursor calls**, including **29,155 live original comparisons**; the two native-only calls are the large unmatched-angle cursor stress case. Source-bound retained controls and complete Unicode digests run even when the live oracle is absent. Ordinary regressions do not require Rust or a network connection.

## Reproduce

```sh
python3 hia/tests/build_alnum_oracle.py \
  --cargo /absolute/path/to/cargo-1.98.0 \
  --rustc /absolute/path/to/rustc-1.98.0 \
  --output /new/alnum-original
python3 hia/tests/generate_alnum_original.py \
  --oracle /new/alnum-original/libalnum_oracle.so \
  --unicode-output hia/text/data/alnum_unicode.json \
  --fixture-output /new/alnum_original.json
python3 hia/text/generate_alnum.py --check
PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
PIPECAT_ALNUM_ORACLE=/new/alnum-original/libalnum_oracle.so \
python3 -m unittest discover -s hia/tests -p test_alnum_native.py -v
```

An existing Unicode asset must exactly match the fresh actual-original enumeration. A fixture output must be a new file. Reproducing the tests with the checked-in retained fixture verifies its source and recorder bindings before execution.
