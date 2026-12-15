# Native text operations

`markup.hia` implements all four operations in the original
[`markup_utils.rs`](../../rust/crates/pipecat-text/src/markup_utils.rs), plus
Unicode scalar counting and character-to-byte conversion. Strict UTF-8 checks,
tag matching, text copying, character traversal and run grouping execute as
direct HIA machine code. There is no host regular-expression engine or string
callback in the resulting module.

This is one component of `pipecat-text`. Native alphanumeric folding and cursors
are implemented in the separate module below. SentenceX segmentation, general
language normalization, text aggregation, Markdown filtering, alignment,
sequencers and processor integration remain separate migration work.

The [Markdown block-state module](../docs/markdown_blocks.md) separately
qualifies public code-block/table removal and interruption/reset methods. Its
seven native tests do not establish the complete CommonMark filter.

The [multi-context aggregated frame sequencer](../docs/aggregated_sequencer.md)
now qualifies all public constructors and lifecycle methods, including interleaved
contexts, skipped text, word callbacks, close and interruption. Its original
semantic errors preserve the observed partial state; byte-profile and allocator
refusals remain atomic. SentenceX-driven aggregation and TokenFrameSequencer
remain separate work.

## Borrowed API

Every buffer parameter becomes `(pointer, uint64_length)`. Exported buffer
functions return a uint64: high 32 bits contain the foreign-buffer ABI status;
interpret the low 32-bit Core result only when the high word is zero.

| Entry | Arguments | Successful Core result |
| --- | --- | --- |
| `pc_text_strip_markup` | Source `readbuf`, output `mutbuf` | Output UTF-8 byte length |
| `pc_text_strip_complete_markup` | Source `readbuf`, output `mutbuf` | Output UTF-8 byte length |
| `pc_text_split_markup_runs` | Source `readbuf`, descriptor `mutbuf` | Descriptor count |
| `pc_text_raw_offset_after_clean_chars` | Source `readbuf`, wanted scalar count `usize` | Original Unicode scalar offset |
| `pc_text_scalar_count` | Source `readbuf` | Unicode scalar count |
| `pc_text_char_to_byte` | Source `readbuf`, scalar offset `usize` | UTF-8 byte offset, clamped to input length |

`pc_text_markup_whitespace(cp:u32) -> bool` is a scalar predicate for the exact
whitespace set used by original run tokenization. It includes the information
separators U+001C–U+001F, in addition to Rust's Unicode White_Space set.

Core errors are `0x80000001` for invalid UTF-8 and `0x80000002` for insufficient
output capacity. All functions validate the complete input before producing
output, including a malformed suffix after otherwise valid text. Capacity is
computed before writing; failures preserve every output byte. Success preserves
unused output capacity. Strings do not receive an implicit trailing NUL.

Each borrowed range is at most 1 MiB. Mutable ranges must be disjoint from all
other nonempty ranges in a call. Null nonempty, overflowing and oversized
ranges are rejected by the shared ABI. The caller supplies live allocations;
numeric guards do not prove pointer validity. Unaligned buffers are supported.
The module does not retain pointers after a synchronous call.

## Exact source behavior

`strip_markup` treats every `<` outside a tag as the beginning of a tag and
discards characters through the next `>`. An unfinished tag discards the rest
of the input. A `>` outside a tag remains text. This fragment-tolerant behavior
also removes `<>` and does not implement an XML parser.

`strip_complete_markup` removes precisely the original regex matches
`<[^>]+>`. The interior must contain at least one character. Therefore `<>`
survives, `<<>` is removed, and an unmatched final `<...` remains text.
Whitespace, line breaks, another `<`, and quote characters may be inside a
match. A quoted `>` ends the match, because the original regex is not aware
of XML quoting. The native scanner preserves those distinctions.

`raw_offset_after_clean_chars` counts visible characters under the fragment
rule but returns an offset in the original string, including skipped tags.
Both counts use Unicode scalar values, not UTF-8 bytes or grapheme clusters.
Zero requested characters returns zero; requesting more visible characters
than exist returns the original scalar length. For example, five visible
characters of `<speak>hello</speak>` map to original offset 12.

`split_markup_runs` first finds all complete nonempty tags. If there are none,
the entire nonempty input is one run, even when its whitespace changes; empty
input has no runs. Otherwise it tokenizes on transitions between whitespace
and non-whitespace characters. A token is tagged if any of its bytes overlap
a complete tag. Consecutive tokens with equal tagged status are merged. The
tag characters and all original whitespace remain in the output runs.

The descriptor output stores one pair of little-endian uint64 words per run:
its UTF-8 byte offset and byte length. Descriptors are consecutive, nonempty,
and cover the original source exactly. They borrow source bytes instead of
allocating the original Rust `Vec<String>` representation. The caller must
retain those bytes while using a descriptor. A descriptor allocation needs
16 bytes per run; the 1 MiB descriptor range bound can reject highly fragmented
inputs even when their source fits the input bound.

## Verification and actual Rust comparison

The normal test suite requires only the pinned HIA compiler and Python test
driver:

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta \
  python3 -B hia/tests/test_text_markup_native.py
```

The optional original oracle copies `markup_utils.rs` byte for byte, retains
its actual `regex` dependency, and adds a test-only FFI bridge plus the exact
shared whitespace predicate. Dependency versions and checksums must match the
original `rust/Cargo.lock`. This is a standalone oracle build; it does not
qualify the full Rust workspace or its separate minimum-toolchain requirement.

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta \
  python3 -B hia/tests/test_text_markup_native.py \
  --build-original-oracle /tmp/pipecat-markup-original \
  --report /tmp/pipecat-markup-verification.json
```

Use `--cargo` and `--rustc` to select explicit executables. An existing library
can be passed with `--oracle-library` or `PIPECAT_MARKUP_ORACLE`. The builder
records original source, bridge, lock, dependencies, toolchain and library
identities; no reference code is linked into the HIA module.

The qualified run passed all **8 tests with zero skips** and **13,980 paired
calls against the actual Rust implementation**. It also replayed all **73
original markup source fixtures**, compared 2,500 generated documents against
an independent regex model, and traversed every Unicode scalar through the
native UTF-8 cursor. Tests cover nested/empty/unfinished tags, whitespace token
boundaries, exact 1 MiB input, capacity and invalid-input atomicity, output tails,
canaries and borrowed-ABI refusals. Default CI always executes the original
fixtures; it accurately reports whether the optional live oracle was used.

## Literal tags and concatenation

The separate [literal module](../docs/literal.md) implements the original
proper-prefix suffix matcher, ordered start/end-tag state, whitespace-aware
concatenation and sentence-punctuation predicate. It uses character counts for
cursors and return values, and native KMP for non-overlapping delimiter matches.
Its concatenation whitespace follows Rust and therefore preserves U+001C–U+001F.

Thirteen native tests passed against 15,254 actual original Rust data calls;
the punctuation predicate was compared across every valid Unicode scalar.
All admission and capacity failures preserve caller output and work buffers.
The explicit profile is at most 128 records, 256 UTF-8 bytes per delimiter or
candidate, and 1 MiB per borrowed range and untrimmed concatenation result.
SentenceX segmentation, language normalization and complete aggregators remain
separate migration work.

## Alphanumeric folding and cursors

The [alphanumeric module](../docs/alnum.md) implements all seven original
`alnum_utils.rs` functions: trailing-punctuation removal, typography folding,
matching folding, alphanumeric filtering/detection, and both scalar-cursor
advancement rules. Generated HIA decision trees preserve the actual original
Unicode category, lowercase and per-scalar decomposition versions. No Unicode
lookup, regex engine or Python callback executes in the native runtime.

All 1,112,064 valid Unicode scalars and 29,155 complete text/cursor calls were
compared with freshly compiled original Rust. Ten tests passed with zero skips;
the same tests also passed using the mandatory retained reference data alone.
The complete profile, original markup distinctions, cursor cleanup, atomic
capacity behavior and limits are specified in the module document.

## Owned text segment alignment

[`segment_map`](../docs/segment_map.md) implements the original bounded
TextSegmentMap construction, explicit segment validation, matching, cursors,
snapshots and reset in native HIA. It copies and owns source text in the caller's
persistent state buffer. The retained qualification contains 778 original cases,
8,254 events and 9,002 complete snapshots, including all 41 upstream traces;
10 tests also passed 18,034 fresh original Rust calls. The native tracker below
now builds on this map. Higher-level context/aggregation and sequencers remain
separate work, and provider reports do not establish audio-device playout.

## Owned word completion and compact state storage

[`word_completion`](../docs/word_completion.md) implements the bounded original
WordCompletionTracker lifecycle over owned segment-map state, including advanced
maps, source spans, evidence, generation rules, completion and reset. Its native
observations agree with two independent complete-crate original Rust builds.

The [compact tracker bank](../docs/word_completion_bank.md) now persists several
of those exact states in one bounded caller-owned buffer. It restores original
offsets and all owned bytes before validation or continued event processing.
Seven tests passed with all 808 original traces, 8,229 exact state roundtrips,
the original 256-slot capacity and an exact 1 MiB bank. Sorting, replacement,
removal, erasure and allocation failures are transactional. The bank's byte
profile is separate from the original slot limit. It issues no context, segment
or frame identifiers, and does not implement the complete TTS aggregate owner.

## Word timestamp punctuation merging

[`word_timestamps.hia`](word_timestamps.hia) implements the complete bounded
original `merge_punct_tokens` transformation. It preserves per-token markup
classification, punctuation grouping, Rust trim and the first token's exact
64-bit timestamp. Input and output use explicit 16-byte rows and UTF-8 pools;
validation and measurement precede atomic publication, with no allocation.
The [contract and original execution evidence](../docs/word_timestamps.md)
record 4,625 exact native cases, three explicit out-of-profile original
successes, and independent full-crate Rust builds on two hosts.
