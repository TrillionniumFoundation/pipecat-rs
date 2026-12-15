# Native WordCompletionTracker

`text/word_completion` implements the complete original
`pipecat_text::WordCompletionTracker` lifecycle over native `TextSegmentMap`.
The production dependency closure contains HIA only. Rust is used by the
independent qualification oracle; Python authors deterministic HIA and transports
test bytes, without providing a runtime tracker implementation.

This is the WordCompletionTracker boundary. It does not claim completion of the
entire text crate or the remaining repository migration. Text completion,
provider reports, reconstructed source spans, and all views are textual evidence;
none of them confirms that audio played.

## Persistent state and calls

The caller owns two disjoint buffers: a tracker with a **135,424-byte owned
prefix**, and a native segment-map state. Both buffers must remain paired and
must only be changed through tracker operations after initialization. A larger
tracker allocation is allowed; bytes after its owned prefix remain untouched.
The map retains its existing variable-size owned prefix and fixed profile.
Borrowed buffers have the unchanged 1 MiB physical ABI limit.

All exported functions return a physical `u64`: ABI admission status in the high
32 bits, and the following Core result in the low 32 bits. Scalar generations
are full unsigned 64-bit values; presence flags are `u32` restricted to 0 or 1.

| Export | Logical parameters | Core success |
| --- | --- | --- |
| `pc_word_completion_new` | `request: readbuf, generation: u64, display_present: u32, tracker: mutbuf, map: mutbuf` | 0 |
| `pc_word_completion_from_map` | `map: readbuf, generation: u64, has_llm: u32, tracker: mutbuf` | 0 |
| `pc_word_completion_snapshot` | `tracker: readbuf, map: readbuf, output: mutbuf` | bytes written |
| `pc_word_completion_belongs` | `tracker: readbuf, map: readbuf, word: readbuf` | 0 or 1 |
| `pc_word_completion_add` | `tracker: mutbuf, map: mutbuf, generation: u64, word: readbuf, output: mutbuf` | snapshot bytes written |
| `pc_word_completion_complete` | `tracker: mutbuf, map: mutbuf, generation: u64, overflow_present: u32, overflow: readbuf, output: mutbuf` | snapshot bytes written |
| `pc_word_completion_reset` | `tracker: mutbuf, map: mutbuf, generation: u64` | 0 |
| `pc_word_completion_clear` | `tracker: mutbuf, map: mutbuf` | 0 |

`new` accepts the existing [136-byte segment-map request](segment_map.md), with
automatic mode 0 and zero explicit-segment count. With `display_present = 0`,
the display range is ignored and HIA strips only complete `<[^>]+>` markup from
TTS text. Empty `<>` and unmatched `<` are retained. With the flag set, an empty
display string is explicit. The request's existing LLM presence flag determines
source attribution. Absent LLM ranges are ignored. Supplied string byte limits
are checked before the map's `InvalidLimits`, preserving the original order.

`from_map` accepts an existing validated native map, including explicit segments
and a map already advanced by provider events. It leaves **every map byte
unchanged**. Tracker generation is supplied separately; display, source,
reconstruction, and emitted-source positions start at zero, and `last` is absent.
`has_llm` is independent of whether the map was created with an LLM string.

The map's own snapshot export inspects all original map getters and segments.
A separate `text/segment_map` library may be used for this read-only operation.
The tracker snapshot provides `generation`, `is_complete`, `has_unreported_text`,
`last_completion`, and all six accumulated/remaining views.

`reset` requires a strictly greater generation. It rewinds the map, retains its
immutable texts and `has_llm`, zeroes all tracker cursors, clears `last`, and
erases the previous completion payload. Generation wraparound is rejected.
`clear` is an additional ABI retirement operation: it erases both owned prefixes
and invalidates them. Subsequent calls reject retired state until a fresh
constructor initializes it.

## State and snapshot representation

All header integers are little-endian `u64`. Text is exact UTF-8. Character
positions and source spans count Unicode scalar values, while payload lengths
and buffer offsets count bytes. Both `Some("")` and `None` are represented;
their presence flags must not be collapsed.

The tracker starts with a 256-byte header: magic `0x31544357`, used-byte count,
generation, `has_llm`, four tracker positions, forced and unreported flags, and
the last completion's presence/length/span/evidence fields. Word, overflow, and
source text are packed after byte 256. Their maximum lengths are 65,536, 4,096,
and 65,536 bytes. The remainder of the fixed owned prefix is zero after
initialization and every successful event. The implementation validates map and
header ranges, flags, source bounds, and UTF-8 of **each** saved string.

The public snapshot has a 256-byte header:

| Byte offsets | Values |
| --- | --- |
| 0, 8 | Magic `0x31534357`, total snapshot bytes |
| 16, 24, 32, 40 | Generation, complete, has-unreported-text, last-present |
| 48, 56 | Word-present, word byte length |
| 64, 72 | Overflow-present, overflow byte length |
| 80, 88 | Source-present, source byte length |
| 96, 104 | Source span start/end; zero when absent |
| 112, 120, 128 | Last display position, last raw position, last complete |
| 136, 144 | Last suppress-in-context, evidence |
| 152 | `has_llm`; controls presence of both LLM views |
| 160, 168 | Accumulated/remaining user-facing byte lengths |
| 176, 184 | Accumulated/remaining TTS byte lengths |
| 192, 200 | Accumulated/remaining LLM byte lengths |
| 208, 216, 224, 232, 240 | Tracker display, LLM, reconstructed, emitted positions, forced |
| 248 | Version 1 |

The payload contains word, overflow, and source bytes, followed by six views in
the order above. Absent strings take zero bytes. When `last` is absent its
result-only fields are zero. Evidence values are 0 `ProviderReport`, 1
`Resynchronized`, 2 `UnreportedRemainder`, and 3 `AlreadyComplete`. The largest
snapshot is **332,032 bytes**. Snapshot functions touch only the written prefix,
leaving any caller tail unchanged.

## Original behavior preserved

Stale event generations are rejected before word validation. Valid-generation
events still check UTF-8 and the configured word byte limit after the tracker is
complete. `add` calls map belongs before deciding whether raw input was already
consumed. A forced tracker or raw cursor at full TTS length produces
`AlreadyComplete`; the map's broader `is_complete` alone does not cause that
branch. `belongs` delegates to the map even after forced completion.

A matching report advances the map and retains its overflow, leading-duplicate,
and resynchronization behavior. Skipped text uses fragment-tolerant markup
stripping followed by original alphanumeric classification. A skipped range
becomes the frame word. Otherwise, the frame word uses the reported word minus
overflow and, only with `has_llm`, the leading duplicate. Display and source
positions follow the original transformed-segment and unmoved-symbol rules.
Completion can force tracker display/source positions to full text while the
map retains its own cursor values.

`complete` releases remaining TTS text with `UnreportedRemainder` and leaves the
map unchanged. It can produce this result when the map is already complete but
the tracker has not been forced. Absent overflow is ignored; present empty
overflow remains `Some("")`. Subsequent forced completion produces
`AlreadyComplete` after validating any present overflow.

Source spans form a monotonic partition: each span starts at the last emitted
source position and its end never moves backwards. Source text preserves
original whitespace. Word and overflow trim the original Python-compatible
Unicode whitespace predicate, including U+001C through U+001F. Suppression
follows the original transformed-segment or absent/whitespace-only source rule.

## Failure atomicity and temporary ownership

Borrowed-buffer, packet, structural-state, generation, and word admission
happens before event allocation. Each event privately owns three buffers: a
tracker stage, an exact-size map copy, and the existing map advance workspace.
It advances only the private map, computes the complete tracker result, then
measures the snapshot. Caller output capacity is checked before publication.
Output and both states are copied only after all fallible work succeeds. A
refusal leaves both caller states and the complete output buffer unchanged.

Every temporary owner, including partially allocated sets and unsuccessful
constructor work, is completely zeroed and dropped after ending all loans.
Constructors use a private canonical request, map, and alignment workspace.
Publication retains neither these owners nor incoming word/request pointers.
Reset and retirement require no allocation.

Existing map errors are retained. `0x80000019` is `StaleGeneration` and
`0x8000001a` is temporary allocation failure. Native packet/profile/UTF-8/state/
capacity errors remain distinct from original typed semantic errors. Physical
ABI rejection precedes Core execution, as in the existing map ABI.

## Qualification

The frozen test oracle compiles complete, unchanged original `pipecat-text`
and `pipecat-core` crates under the original lock and Rust 1.99.1. The 808 traces
contain all 263 upstream tracker traces and directed generation, markup,
Unicode, limit, completed-state, explicit-map, and preadvanced-map controls.
The fixture binds every observation to the actual oracle execution digest as
well as source, bridge, builder, cases, and dependency identities. Mutating
retained results is an explicit negative control.

The first complete native run compared all **808 traces, 7,444 events, and 9,014
tracker/map snapshots** against both retained observations and fresh execution
of the independently compiled original `.so`, with zero differences. Fresh
execution made 1,616 original trace calls, covering 14,888 original event calls
and 18,028 original snapshot calls. The source-bound observation digest is
`29285a22d513e449fe6208d0723d7e7deb71d9d2f5950b2f168d3520ac080d99`.
The retained gzip SHA-256 is
`44faea9c6dbec602ceb7b4a3223e6163d1ca77415b396cd92139fc602fa138ca`.
Set `PIPECAT_WORD_COMPLETION_ORACLE` to the independently compiled library for
fresh execution in addition to retained data.

Two independently built original libraries were exercised: the CI artifact
`72978e2eb4638f89d0c46719e98cd423f479c4235a6e873c4770b9edb658f54a` and the ai395 artifact
`cb5cd20827db602968550bd8d90d1d9f50409b3fab7fd497092a4f1a4abc0d5c`. Their complete observations are
identical. The second-host run passed all **11 tests in 41.421 seconds**, including
fresh plus retained comparison, evidence-mutation controls, deterministic author
reproduction, and the maximum 332,032-byte snapshot. Inputs were overwritten
after publication to verify that saved text is independently owned. Absent
overflow ignores invalid UTF-8 and oversized content, while physical ABI checks
still apply.

Native tests also exercise exact and undersized capacities, malformed states
and UTF-8 partitions, stale-generation ordering, independent `has_llm`, reset
and retirement erasure, unaligned buffers, and ABI alias/range/null rejection.
Real libc ownership observation covers 63 calls, including 36 allocation faults
and eight admission refusals with zero allocation. All owners are released and
no dirty free is observed. The observer has a dirty-free positive control and
runs no production parsing or tracker logic.

The generated closure has 125 functions and 14,570 assembly lines, with at most
16 block parameters. It stays within unchanged 128-function and 16,384-line
authoring gates. The pinned backend emits machine code directly, without
C/Rust/LLVM code generation or production oracle dependencies. Reproduce with
`generate_word_completion.py --hepta <pinned-source> --check`.
