# Native TTS frame conversion and shared identities

`text/tts_alignment_frames` implements the complete original
`TtsAlignmentFrames::new` and `convert` behavior over typed events. Conversion,
anchor/source-part updates, generated names, shared counter increments,
retirement, and audio metadata execute in native HIA. The separate
`text/tts_frame_identity` module supplies the serialized runtime's shared
identity state. Python authors and tests the modules; it does not implement
their production transitions. Original Rust is used only as a differential
oracle.

The frozen source of the original oracle is commit
`eb9e9019ec15db8f65784e7619e2eda856f85a8f`, tree
`a6df0f2983b345b4c1a6b824f53eaa4ac7e5947b`. The actual Rust 1.99.1 build on
ai395 used `--locked --offline`, with no source transformations. There are
**102 build-input bindings**: 99 unchanged Rust/workspace files plus the bridge,
builder, and cases. The GitHub workflow is one additional Git provenance
reference, not an input compiled by this ai395 build. The 1,111,948-byte archive
was downloaded in 17 pages bound to one immutable version, then checked against
the whole-file SHA-256 and its five-file manifest. Its SHA-256 is
`57431ad4b2736bdc3c39fdc480cf685a451ba313e188f8e279c5c283378720d0`.

The independent GitHub run `49482025886`, job `152327596840`, also completed
successfully. Artifact `16853238916` has ZIP SHA-256
`eb4d05368d1df78cc406d761629bb3c3036471daff93e171fc336dc382ba222b`.
All 13 artifact bindings and the same 102 build-input bindings plus workflow
reference were checked. The CI-built library was then executed fresh for all
764 traces on ai395; every observation equals the separately built ai395
library's result. The retained fixture remains the first fully verified ai395
fixture. Its observation digest, shared by both independent builds, is
`4c69ff2adbf2257826611f29cb88a525dffc2e0ce33b19e80b5e05d51e72cde7`.

## Executed qualification

The nine native tests in `test_tts_alignment_frames_native.py` pass. The direct
oracle was executed fresh for every trace and checked against both its retained
fixture and the HIA result. These counts describe executed observations; inputs
after a constructor failure are not counted as executed events.

| Corpus or control | Actual result |
| --- | --- |
| Direct original mapper | 764 traces; 760 successful constructions, 4 constructor errors |
| Direct conversion | 1,787 batches, 5,064 events, 4,468 returned Frames, 66 semantic errors |
| Direct identity consumption | 4,760 Frame IDs and class names, including 292 discarded Frames |
| Original aggregate event corpus | 558 successful traces, 3 mapper-constructor errors; 5,096 conversions, 6,434 events |
| Aggregate frame witness | 5,237 returned Frames and 5,238 allocations, including one discarded Frame |
| Actual allocator interception | 89 calls, 55 injected failures, 12 allocation-free calls; zero live owners or dirty frees |
| Capacity and ABI | Exact 1 MiB pool success; one-byte over-profile rejection; short outputs, null/overflow/overlapping and unaligned views |
| Counter boundary | Native Frame and class-name `u64::MAX → 0` wrapping; checked context-owner exhaustion |

The aggregate corpus checks frame conversion of the original observed events.
The separate aggregate owner is responsible for native tokenization, timing,
early queues, and bridge transitions. This module does not claim those behaviors
merely because their events appear in the mapper corpus. Similarly, the direct
oracle obtains opaque identities from actual original public constructors;
native owner equivalents are issued by HIA, while public generation/serial
witnesses are mechanically transported. That test does not replace or claim a
native sequencer registration implementation.

The counter boundary control injects a valid native state near exhaustion. It
does not claim to have executed `2^64` original Rust allocations. Independent
original replay and native qualification receipts, complete test logs, input
hashes, and artifact hashes are retained in
`hia/docs/evidence/tts_alignment_frames_native.json.gz`.

Root independently rebuilt both ordinary modules in an isolated copy containing
only the published builder and this slice, then reran all nine tests against the
CI-built original library: **9.578 seconds, all passed**. The resulting shared
libraries are byte-identical to the qualified artifacts; Core/input identities
and the object digests recorded by both builds also agree. The uncommitted TTS
aggregate build profile is not needed by either ordinary module. This independent
review and its complete log are included in the same evidence archive.

## Public ABI

The authoritative byte offsets are in
`hia/text/tts_alignment_frames_layout.py`. Core status is a `u32`. The standard
borrowed C adapter returns its ABI admission status in the high 32 bits and
the Core status in the low 32 bits. Mutable ranges must be disjoint from every
other overlapping range. Caller buffers and all input references remain live
for the whole call.

| Export | Parameters in order |
| --- | --- |
| `pc_tts_frame_identity_init` | identity `mutbuf` |
| `pc_tts_frame_identity_validate` | identity `readbuf` |
| `pc_tts_frame_identity_issue_context` | identity `mutbuf`, result `mutbuf` of at least 8 bytes |
| `pc_tts_alignment_frames_new` | identity `readbuf`, context owner/generation/serial `u64`, append `u32`, max anchors `u64`, context name `readbuf`, mapper `mutbuf` |
| `pc_tts_alignment_frames_validate` | mapper `readbuf`, identity `readbuf` |
| `pc_tts_alignment_frames_convert` | mapper `mutbuf`, identity `mutbuf`, event rows `readbuf`, event pool `readbuf`, frame rows `mutbuf`, frame pool `mutbuf` |
| `pc_tts_alignment_frames_retire` | mapper `mutbuf` |
| `pc_tts_alignment_frames_clear` | mapper `mutbuf` |

`init` initializes exactly the identity's 80-byte header, preserving the caller
tail. It rejects a recognizable initialized owner; it must not reset a live
runtime. `issue_context` writes the issued old counter into the first eight
result bytes and advances the native owner counter. `new` initializes the used
mapper prefix and preserves the caller tail. It is not a substitute for erasing
an old mapper: retire or clear existing records before reusing their storage.

## Typed transport

All fields are u64 little-endian. Strings are `(offset,length)` pairs relative
to a separate pool; present strings must be UTF-8, unreferenced bytes are opaque.
Each borrowed extent is at most 1 MiB. Unused fields and absent spans are zero.

TAE1 has a 64-byte header and 384-byte rows. It preserves complete context and
segment identities, outer/inner timing, all completion fields, both spacing
flags, and eight string spans. Promoted uses synthesis/display/original; word
and unreported use optional synthesis(word), original(source), and overflow;
progress uses display/accumulated/remaining; skipped uses display/original and
optional destination; unmatched uses synthesis(word). Aggregation name is
present for every envelope. Only unmatched has no segment. Inner PTS is absent
for promoted, optional for skipped, and present for other variants. Source-span
presence is independent of source-text presence.

TAF1 has a 64-byte header and 320-byte rows for four original Frame variants.
Its output pool first copies the complete used event-pool prefix, preserving
all timed-event references. Native HIA appends actual class#ordinal names,
context names, and literals. All frame rows preserve pipeline PTS and
interruptible=true. Only provider-report word frames carry audio offset bits,
calculated as the original u64-to-f64 conversion followed by division by 1e9.

All instances in one supported runtime exclusively borrow one shared 80-byte
native identity owner. It initializes context-owner issuance to 0, Frame IDs to
1, and four name counters to 0. No host business code changes these counters.
Cloning it or creating several independent identity owners is outside this
singleton contract; it does not supply process-global uniqueness or arbitrary
process-global atomics. Mapper state retains configuration and complete context
identity in a 128-byte header, followed by the context string and sorted 40-byte
anchor rows. Each anchor stores the exact emitted ID and source-part flag.

## Transactions and error order

`convert` admits the complete typed state and event batch before acquiring five
private owners: mapper, identity, frame rows, frame pool, and 256-byte work.
It then runs the native converter and checks caller capacities before a
non-failing publication. Every temporary owner is completely zeroed before
release, including all allocation-failure and semantic-error paths. Shrinking
mapper state erases retired bytes; output and caller-capacity tails remain
unchanged. Successful empty batches still publish a valid frame header and the
complete event-pool prefix.

The original per-event order is retained: full context identity first, then
retirement of an unrelated pending completion, then the event's original
checks. Duplicate promotion checks the live-anchor limit before allocating;
when insertion itself finds a duplicate, the new Frame/name have already been
consumed and its new ID has replaced the anchor. The source-part flag survives
that replacement. Non-provider progress skips anchor lookup and allocation
after the context/retirement checks. A complete word retains its anchor across
immediately following progress for the same complete segment identity. No
extra context-to-segment owner/generation equality rule is invented, and
completion generation and arbitrary typed source spans are preserved.

The main owner completes its bridge operation before converting the batch.
Original semantic conversion failures discard the whole output but preserve
already consumed Frame IDs and names. The main owner then cancels and calls
allocation-free retire to erase anchors while retaining mapper configuration.
Native infrastructure refusals instead roll back all four state stages and
outputs. Full clear is separate and invalidates the mapper.

The HIA-only `_pc_taf_run` entry accepts mapper, identity, event rows, event pool,
frame rows, frame pool, and a 256-byte work view. Its mutable views must already
be private transaction stages; it may modify them on any refusal. It does not
allocate or provide a second transaction. This is an internal HIA composition
interface, not an additional public borrowed C export. The outer aggregate
transaction owns rollback and cancellation across all its persistent buffers.

Infrastructure errors 0x80001901..1906 are BAD_INPUT, BAD_STATE, SMALL, ALLOC,
PROFILE, INTERNAL. Original semantic errors 0x80001911..1915 are InvalidLimits,
UnknownContext, UnknownSegment, frame-anchor limit, and **context-owner issuance
IdentityExhausted**. The last code is only the original sequencer's checked
owner counter; the mapper has no Frame-ID exhaustion error. Frame IDs and class
name ordinals use their original release-build u64 wrapping increments, with
the name counter advanced before the Frame ID. Default
context/slot limits remain unchanged. Neither textual completion nor these
frames establishes playback confirmation.

## Bounded implementation scope

The default 256 live-anchor limit is retained. A caller may request any nonzero
`u64` anchor limit; byte-profile admission is separate from that original
semantic limit. A native boundary control admits 26,211 sorted live anchors in
one particular nearly-full 1 MiB mapper and rejects one more record atomically.
The exact byte capacity varies with the context name. No fixed array silently
reduces the original defaults. Typed input rows, pools, state, and output views
each retain the unchanged 1 MiB extent limit.

The identity closure is 11 functions / 246 assembly lines. The mapper's complete
dependency closure is 63 functions / 4,071 lines, with at most 16 block
parameters. Both were compiled with the pinned ordinary native builder. This
does not claim a cold-selfhost run or a native module-graph linker. The emitted
machine code has no Python, Rust, C-generated, LLVM, assembler, or hosted
business fallback; its ordinary allocation and memory foreign calls remain
subject to the tested owner and borrowed-range contracts.
