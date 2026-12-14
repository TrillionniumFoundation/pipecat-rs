# Native TextSegmentMap

`text/segment_map` implements the complete bounded `TextSegmentMap` constructor,
explicit segment validation, provider-word matching, cursor updates, observations,
and reset from `rust/crates/pipecat-text/src/text_segment_map.rs`.

These are **provider-report text positions**. Textual completion and
resynchronization do not establish audio-device playout or a transport
acknowledgment. A transformed segment holds original and LLM attribution until
the segment finishes; expansion lengths never interpolate an original span.

Production execution is direct HIA machine code. The module reuses frozen
`text/alnum`, `text/markup`, and `protocol/utf8`. HIA owns the diff, matching,
iteration, validation, state transitions, and copied texts. Python authors Core
and transports test buffers. Rust supplies an independent test oracle.

WordCompletionTracker, context management, sequencing, and the remainder of the
text crate are separate migration work.

## Fixed profile

Every borrowed buffer retains the existing **1 MiB** maximum extent.

| AlignmentLimits field | Original default | Native maximum |
|---|---:|---:|
| `max_text_bytes` | 65,536 | 65,536 per text |
| `max_tokens` | 4,096 | 4,096 per stream |
| `max_segments` | 4,096 | 4,096 |
| `max_word_bytes` | 4,096 | 4,096 |
| `max_diff_work` | 4,000,000 | 4,000,000 |
| `lookahead_words` | 3 | 4,096 |

The first five fields must be positive; zero lookahead is supported. Larger
configured maxima return PROFILE. Original semantic limits apply before
tokenization, diffing, and accepting a word.

Explicit records also have a **131,072 cumulative referenced-byte** budget,
summing original and TTS fragment lengths. This bounds admission when records
repeat the same input ranges. Every valid explicit map within the two 65,536-byte
global text limits fits: its fragments concatenate exactly to those texts.

| Buffer | Sufficient capacity |
|---|---:|
| Persistent state, any admitted map | 528,672 bytes |
| Constructor scratch | 622,848 bytes |
| Advance scratch | `288 + max_word_bytes`, at most 4,384 |
| Snapshot output, any admitted map | 561,280 bytes |
| Default request header | 136 bytes |

Smaller persistent state and snapshot buffers work when the actual result fits.
Constructor scratch has the fixed requirement above. Successful writes preserve
unused tails. State and externally observable outputs remain unchanged on every
validation, profile, capacity, or ABI rejection. **Scratch may change on a Core
rejection.** Retrying with sufficient capacity produces the same result.

## Exports and ownership

Borrowed functions physically return `u64`: owner/ABI status in high32, Core
result in low32.

| Entry | Logical arguments | Core success |
|---|---|---:|
| `pc_text_segment_map_default_packet` | output | 136 |
| `pc_text_segment_map_create` | request, state, scratch | 0 |
| `pc_text_segment_map_belongs` | state, word | 0 or 1 |
| `pc_text_segment_map_advance` | state, word, scratch | 0 |
| `pc_text_segment_map_snapshot` | state, output | bytes written |
| `pc_text_segment_map_reset` | state | 0 |
| `pc_text_segment_map_clear` | state | 0 |

Request and word are readonly. State is readonly for belongs/snapshot and mutable
for construction, advance, reset, and clear. Mutable ranges must be disjoint from
every other range; readonly ranges may alias. Unaligned addresses are supported.

Construction copies all three effective texts; the input allocation can then be
changed or released. Segment ranges refer to owned copies. The caller owns the
state allocation. Reset preserves immutable alignment and resets every original
cursor and last-event field, including clearing reserved overflow storage.

Clear is an additional buffer-retirement entry: it zeroes the used state prefix,
preserves its tail, and invalidates the state until construction succeeds again.
The original has no named clear method; owned-map drop supplies the corresponding
lifetime boundary.

## Constructor transport

Integers are unsigned 64-bit little endian. Transport offsets and lengths count
UTF-8 **bytes** from the request start.

| Byte offset | Field |
|---:|---|
| 0 | Magic `0x31504d53` |
| 8 | Mode: 0 automatic diff, 1 explicit |
| 16 | LLM presence: 0 absent, 1 present, including empty |
| 24, 32, 40 | Maximum text bytes, tokens, segments |
| 48, 56, 64 | Maximum word bytes, diff work, lookahead words |
| 72, 80 | TTS offset and length |
| 88, 96 | Original/display offset and length |
| 104, 112 | LLM offset and length; ignored when absent |
| 120, 128 | Explicit records offset and count |

The default-header entry writes original limits, automatic mode, absent LLM, and
empty text ranges at byte 136. Callers mechanically supply payloads and their
offsets. Absent LLM uses original text.

Each explicit record is 48 bytes:

```text
original_byte_offset, original_byte_length,
tts_byte_offset, tts_byte_length,
original_start_scalar, original_end_scalar
```

Original start/end are Unicode **scalar** positions. HIA validates UTF-8,
contiguous original spans, exact prefix equality of both fragment streams, and
complete coverage of both texts. Empty fragments and empty segment lists retain
the original behavior. Automatic mode requires zero explicit records.

## Snapshot transport

Snapshots contain the complete original public observations. The 128-byte header
contains sixteen u64 fields:

```text
raw_pos, user_facing_pos, llm_pos, llm_reported_pos,
last_completed_index_or_U64_MAX,
overflow_present, overflow_byte_length,
last_leading_duplicate, last_resynchronized,
in_transformed_segment, is_complete, segment_count,
tts_byte_length, original_byte_length, llm_byte_length, format_version_1
```

The owned texts follow in TTS/original/LLM order. Each segment then has this
56-byte header, followed by original bytes and TTS bytes:

```text
original_start_scalar, original_end_scalar, is_transformed,
tts_alnum_count, original_alnum_count,
original_byte_length, tts_byte_length
```

The last payload is optional overflow. Observed positions count Unicode scalars.
Presence fields preserve optional values; overflow retains provider casing and
punctuation. All successful output tails remain unchanged.

## Core and owner errors

| Core value | Meaning |
|---|---|
| `0x80000001` | Invalid UTF-8 |
| `0x80000002` | Insufficient state, output, or scratch |
| `0x80000003` | Native profile or reference-byte budget |
| `0x80000004` | Invalid request format, range, or mode |
| `0x80000010` | Original InvalidLimits |
| `0x80000011` | Original text-byte limit |
| `0x80000012` | Original token limit |
| `0x80000013` | Original segment limit |
| `0x80000014` | Original word-byte limit |
| `0x80000015` | Original diff-work limit |
| `0x80000016` | Original InvalidSegments |
| `0x80000017` | Original UnalignedLlmText |
| `0x80000018` | Missing or malformed native state |

Owner high32 status: 1 excessive extent, 2 nonempty null range, 3 pointer wrap,
4 forbidden mutable alias. Owner refusal precedes Core and writes nothing.
State is opaque and must retain its exact returned contents between operations.
Admission checks include layout, cursor ranges, segment boundaries, and UTF-8.

## Exact matching and cursor semantics

The implementation retains the original ordering of literal variants, folded
variants, fragment-markup matching, bounded lookahead, exhaustion, and no-match
handling. Literal matches permit partial CJK words; folded matches require the
same alphanumeric boundary as the source. The original per-scalar NFD rule and
mixed Unicode databases are inherited from the qualified alnum module.

Python whitespace includes U+001C through U+001F. Automatic tokenization preserves
leading/trailing empty tokens. Alignment uses the same longest contiguous token
match and earliest-original/earliest-TTS tie rule. Adjacent matching blocks merge;
equal spans split into the original tagged/untagged markup runs.

Stable token sorting replaces the source HashMap lookup. Sparse DP stamps replace
temporary maps; reverse position traversal preserves the previous row and an
explicit tie comparison preserves earliest positions. Diff work counts every
equal-token TTS position, including positions outside the current subrange, as
the original does.

Complete-markup and fragment-markup operations remain distinct. Literal angle
brackets, empty tags, unfinished tags, punctuation-only words, repeated punctuation,
transformed spans, and separate attributed/reported LLM cursors keep their source
behavior. Empty word events reset last-event metadata but do not move cursors.

## Work and compiler budgets

The native constructor requires 622,848 scratch bytes for token records, stable
sort indexes, sparse DP values/stamps, bounded region stack, matching blocks, and
staged segment ranges. A successful map requires at most 528,672 state bytes.

Last-closing-bracket hints make a run of unfinished angle brackets linear for
complete-markup iteration. Token indexing uses a stable merge sort. Matching
blocks use bounded insertion ordering; punctuation-only substring membership
uses prefix comparisons. The fixed text/token/word/lookahead ceilings bound these
operations, with worst-case block ordering quadratic in matching-block count and
symbol membership quadratic in the text/word product. The profile defines
supported work sizes; it does not promise a realtime deadline for every input.

The measured 65,536-byte unfinished-markup regression took **0.06134 seconds** for
native construction, belongs, snapshot, and test transport on ai395. This is one
recorded regression measurement, not an isolated kernel or whole-application
benchmark.

The generated module has **69 functions / 4,422 lines**. The exact assembled
closure, including unchanged dependency files, has **110 functions / 12,757
lines**. The generator also verifies the complete Core graph before emitting the
module. All remain below the unchanged **128-function, 16,384-line** profile;
maximum block arity is 16. No evaluator or ABI limit was raised.

`segment_map_core.py` is authoring-only typed input. Its generator uses the
SHA-pinned SSA/CFG authoring aid from the locked Hepta checkout, verifies the
complete Core graph, and emits checked-in HIA. The normal compiler independently
admits that HIA. The authoring source is never evaluated for production text
alignment. All 274 locked compiler files are checked before regeneration.

## Original-source qualification

`build_text_segment_map_oracle.py` copies the complete, unchanged original
alnum_utils, markup_utils, unicode_categories, and text_segment_map modules. It
also copies the exact byte span of `pub(crate) fn char_to_byte` from string.rs.
The extraction offset and SHA, complete module hashes, original Cargo.lock,
resolved package checksums, Rust 1.98.0 compiler, bridge, builder, and artifact are
bound in the receipt. The bridge performs binary transport and public snapshot
serialization; expected matching and state transitions come from original Rust.

The retained corpus contains **778 constructor cases**, **8,254 events**, and
**9,002 full snapshots**. Inputs include all **41 TextSegmentMap traces** in the
upstream alignment trace fixture, repeated-token combinations, deterministic
multilingual random sequences, explicit provenance and malformed segments,
all semantic limit categories, exact 65,536-byte texts, unfinished markup,
4,096-byte words, and 4,096 explicit segments.

The latest live run made **18,034 original Rust calls** and passed all **10 native
tests without skips** in **2.390 seconds**. The tests also exercise source ownership,
reset/retirement, capacity retries, invalid UTF-8, malformed state, readonly and
mutable alias rules, null/wrapped extents, unaligned buffers, complete output
canaries, and deterministic regeneration.

Retained controls bind both request definitions and the upstream trace fixture.
The complete snapshot payload is compressed with an independent SHA256 check.
Ordinary CI executes the same native comparisons without requiring Rust; setting
`PIPECAT_SEGMENT_MAP_ORACLE` additionally reruns live original calls.

Qualified original artifact SHA256:

```text
b90bf04b483c443f1fe95eb942481bca41ff4cf715728f29650fef45a18f20b4
```

Retained fixture SHA256:

```text
b76e6d47852d28d02eaa7a0ad1f043d84adfe8530e8cb3e5cc43c3e435c8a29e
```

## Reproduction

```sh
python3 -I -B hia/text/generate_segment_map.py --hepta "$PIPECAT_HEPTA_ROOT" --check
python3 -I -B hia/tests/build_text_segment_map_oracle.py \
  --output /tmp/segment-original-new --cargo /path/to/pinned/cargo --rustc /path/to/pinned/rustc
python3 -I -B hia/tests/generate_text_segment_map_original.py \
  --oracle /tmp/segment-original-new/libtext_segment_map_oracle.so \
  --output hia/tests/data/text_segment_map_original.json
PIPECAT_SEGMENT_MAP_ORACLE=/tmp/segment-original-new/libtext_segment_map_oracle.so \
  python3 -I -B -m unittest discover -s hia/tests -p test_text_segment_map_native.py -v
```

Build directories must be new. `PIPECAT_HIA_BUILD_DIR` may select a current,
source-bound prebuilt tree; the loader verifies source/dependencies, ABI, locked
compiler identity, and artifact before loading. Direct-code claims do not assert
whole-language soundness, backend refinement, whole-program HIA, or migration
completion of the remaining crate.
