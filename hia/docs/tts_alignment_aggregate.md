# Native complete-aggregate TTS alignment lifecycle

text/tts_alignment_aggregate implements the request-level lifecycle of the original
[TtsAlignment](../../rust/crates/pipecat-text/src/tts_alignment.rs) together with
[TtsAlignmentFrames](../../rust/crates/pipecat-text/src/tts_alignment_frames.rs),
within the explicit byte and work profile below. Every registration at this
entry point means **complete=true**. This module does not accept incomplete
token aggregates and does not qualify SentenceX or token streaming.

The production closure contains HIA only. Native code owns the segment queue,
compact word trackers, pending and early provider reports, playback baseline,
timestamp calculations, completion and skip ordering, cancellation, Frame
identity allocation, names, source-part continuation, and anchor retirement.
The Python test transport only encodes requests and decodes native bytes.
It does not fill anchors, assign IDs, infer timestamps, or reproduce the
alignment algorithm.

## Lifecycle and ownership

A caller initializes one native 80-byte identity owner with
pc_tts_frame_identity_init and shares that same owner among every alignment
instance in the runtime. Calls borrowing this owner must be serialized.
The pinned HIA interface provides synchronous exclusive buffer borrowing;
it does not provide a process-global atomic singleton. Creating independent
identity owners, cloning an owner, resetting a live owner, or concurrently
borrowing one is outside this global-identity contract. Context owners are
issued natively with checked exhaustion. Frame and per-class name counters
have the original unsigned wrapping behavior.

Each alignment has three independent caller-owned buffers:

| Buffer | Contents |
| --- | --- |
| main | Configuration, context identity, clock, aggregate/skip queue, provider reports, pending metadata |
| bank | Compact exact tracker/map states keyed by segment serial |
| mapper | Context configuration and Frame anchors/source-part state |

An inactive tracker retains its actual owned prefix in
[text/word_completion_bank](word_completion_bank.md). A step restores the
complete qualified tracker and map into private workspace, executes the
original tracker operations in HIA, and packs the resulting state again.
There is no 256-by-full-tracker permanent array and no reduced default slot
limit. The native default remains 32 contexts and 256 slots, with the complete
original 13 configured limits.

The constructor publishes all three states only on success. Operations
register complete prepared text, skip text, accept provider words, start
playback, finish audio, finalize, cancel, observe a boundary, and observe a
snapshot. Both Words and CompletionOnly reporting modes are supported.
Finish without playback, replay of early reports, buffered unmatched words,
duplicate reports, skipped segments between spoken segments, exact source
spans, suppressed source text, and decreasing provider timestamps follow the
original operation order.

Successful calls publish caller-owned event descriptors, Frame descriptors,
and one shared string pool. Event references address the retained prefix of
this output pool, and Frame names/context strings are appended in HIA. No
published descriptor references a private arena or a released tracker.

## Borrowed ABI

Every descriptor integer is little-endian. Each borrowed parameter becomes a
pointer and a u64 extent in the foreign ABI. The physical return is u64:
foreign admission status occupies the high 32 bits and the Core result
occupies the low 32 bits.

| Export | Logical parameters | Core success |
| --- | --- | --- |
| pc_tts_alignment_aggregate_new | request readbuf, identity mutbuf, main mutbuf, bank mutbuf, mapper mutbuf | 0 |
| pc_tts_alignment_aggregate_step | main mutbuf, bank mutbuf, mapper mutbuf, identity mutbuf, request readbuf, events mutbuf, frames mutbuf, pool mutbuf | 0 |
| pc_tts_alignment_aggregate_snapshot | main readbuf, bank readbuf, mapper readbuf, identity readbuf, snapshot mutbuf | 192 |
| pc_tts_alignment_aggregate_clear | main mutbuf, bank mutbuf, mapper mutbuf, identity readbuf | 0 |
| pc_tts_frame_identity_init | identity mutbuf | 0 |
| pc_tts_frame_identity_validate | identity readbuf | 0 |

Nonempty mutable ranges must be disjoint from every other borrowed range.
Exactly adjacent ranges and unaligned pointers are accepted. Null pointers
are accepted only with zero extent. The unchanged foreign statuses are
1 oversized extent, 2 nonempty null pointer, 3 pointer-end overflow, and
4 mutable overlap.

### Requests

Requests have a 256-byte header followed by any UTF-8 pool bytes. Every header
cell is u64. The first four cells are magic 0x31515454, version 1, operation,
and the exact borrowed request length. String pairs are absolute byte
offset/length pairs within the request. Repeated and overlapping read-only
spans are permitted. Nonempty spans must begin at or after byte 256;
empty spans may address any in-range position, including the end. Only
referenced spans need valid UTF-8; unreferenced
poison bytes are not interpreted.

The complete machine-readable layout is
[tts_alignment_aggregate_layout.py](../text/tts_alignment_aggregate_layout.py).

| Operation | Value | Fields after the common header |
| --- | --- | --- |
| construct | 0 | generation at 32; append 40; reporting 48; max anchors 56; context span 64/72; language-present 80; optional language span 88/96; 13 limits at 104..200 |
| register complete | 1 | synthesis 32/40; display 48/56; original 64/72; aggregation name 80/88; spaces 96 |
| skip | 2 | display 32/40; original 48/56; destination-present 64; destination 72/80; aggregation name 88/96; spaces 104 |
| provider word | 3 | word span 32/40; original f64 seconds bits 48; spaces 56 |
| start | 4 | now nanoseconds 32; previous boundary nanoseconds 40 |
| finish | 5 | now nanoseconds 32; previous boundary nanoseconds 40 |
| finalize | 6 | no additional payload |
| cancel | 7 | no additional payload |
| boundary | 8 | no additional payload |
| snapshot | 9 | no additional payload |

Reporting is 0 for Words and 1 for CompletionOnly. Boolean fields must be
0 or 1. Provider seconds are interpreted by the native float64 module,
including the original finite/nonnegative checks and conversion to truncated
nanoseconds. The host never converts those timestamp bits.

The ordered limits and original defaults are:

| Limit | Default |
| --- | ---: |
| contexts | 32 |
| slots | 256 |
| pending text bytes | 1048576 |
| text bytes | 65536 |
| tokens | 4096 |
| segments | 4096 |
| word bytes | 4096 |
| diff work | 4000000 |
| lookahead | 3 |
| buffered words | 1024 |
| buffered bytes | 65536 |
| pending events | 2048 |
| pending event bytes | 1048576 |

Context names must contain 1..1024 UTF-8 bytes, optional language strings
at most 64 bytes, and aggregation names at most 128 bytes, following the
original limits. Constructor configuration retains the original nonzero
checks and the checked slot-count rule; lookahead may be zero.

The state retains the original configured u64 values, including accepted
values above the native work profile. Such configuration is not silently
replaced by smaller original semantic limits.

### State and output records

Main state starts with a 512-byte header, then context/language bytes and
variable aggregate, skip, and report records. Offset 8 contains its current
owned prefix length. The compact bank and mapper each carry their own used
prefix in the same cell. All three states are opaque to callers; every public
operation validates their structure, tracker/map pairs, shared context
identity, limits, and cross-buffer relationships before execution. Stored string lengths are
also bounded independently of configured semantic limits before their sums
are checked; a u64 wrap cannot make impossible skip metadata appear valid.

Events use the frozen TAE1 64-byte header and 384-byte row layout. Frames use
the frozen TAF1 64-byte header and 320-byte rows. Their exact tag, presence,
timestamp, completion, source-span, and string-span fields are shared with
[tts_alignment_frames_layout.py](../text/tts_alignment_frames_layout.py).
The Frame converter generates the actual class#ordinal UTF-8 names.

The 192-byte snapshot contains magic 0x31535454, length 192, version 1,
context owner/generation/serial, optional baseline, last PTS, closed flag,
the boundary result, queue/resource counters, next segment serial, sequencer
generation, and current main/bank owned lengths. Boundary overflow is an
explicit snapshot result; no host calculation is needed. A boundary step
returns its status, and the boundary value is available through snapshot.

Bytes beyond each published prefix remain unchanged. clear erases the three
owned prefixes and invalidates those states while preserving their unused
tails and the shared identity owner. Use the cancel operation when the
original terminal cancellation transition and a valid closed snapshot are
wanted.

## Failure order and transactional boundary

All input and existing-state validation precedes private staging. Temporary
owners are cleared before release on every path.

Infrastructure refusals are transactional: malformed descriptors, referenced
UTF-8, invalid stored state/identity, capacity shortages, allocation failure,
and the explicit native representation profile leave every external state,
counter, input, and output unchanged.

Original semantic failures retain original lifecycle behavior. A failure
inside an original apply operation commits the original clock effects that
already occurred, cancels the alignment, drops queued tracker state, and
retires anchors. A Frame-conversion failure also preserves Frame/name
counters already consumed by the original conversion order. It then
publishes the canceled state without publishing the failed batch's output.
Closed errors and boundary errors retain their original non-apply behavior.
Constructor semantic errors after original context-owner issuance preserve
that consumed owner; constructor infrastructure refusals roll it back.

This distinction is tested against original snapshots after every operation,
rather than treating every error as an all-state rollback.

| Core range | Meaning |
| --- | --- |
| 0x80001601 | malformed request or invalid span/bool |
| 0x80001602 | referenced input is not UTF-8 |
| 0x80001603 | invalid or inconsistent persistent state |
| 0x80001604 | caller capacity insufficient |
| 0x80001605 | private allocation failure |
| 0x80001606 | explicit native representation/work profile |
| 0x80001607 | invalid shared identity owner |
| 0x80001610..0x8000162a | original alignment semantic error; exact mapping in the layout |
| 0x80001911..0x80001915 | original Frame-mapper semantic error, preserved as a separate phase |

The compact bank's 0x17 representation errors and the mapper's 0x19
infrastructure errors never masquerade as original alignment cancellation.

## Explicit native profile

Every foreign borrowed extent is at most 1 MiB. The sum of the three
persistent owned prefixes plus the 80-byte identity owner is also at most
1 MiB. Buffer capacities can be larger than their used prefixes, but each
capacity still respects the per-view ceiling. Independent event, Frame, and
string outputs must fit their own 1 MiB bounds.

Tracker execution uses the already qualified bounds: 65536 text bytes,
4096 tokens, 4096 segments, 4096 provider-word bytes, and 4000000 diff work.
Within this representable domain, smaller original configured budgets keep
their original errors and ordering. An input that exceeds the representation
or reaches a physical work bound below a larger configured budget returns an
explicit profile refusal without mutating the alignment; that refusal is not
reported as an original semantic error. A configured lookahead above 4096 is admitted only
when the complete synthesis text has at most 4097 alphanumeric starts, so
the effective native search still covers every possible remaining start.

These are native execution bounds, not additional original Rust errors.
The original unbounded implementation may accept requests outside this
profile. Qualification retains the original default limits and all 575
primary traces, without dropping oversized configured-budget cases.

The exact 1 MiB successful state is independently exercised with six large
pending aggregates. Further growth and playback metadata growth return
0x80001606 without publication; finishing that same state succeeds and
releases all queued trackers. Malformed byte ranges and invalid UTF-8 remain
distinct from these work-profile refusals.

## Source-bound original evidence

[tts_alignment_aggregate_oracle.rs](../tests/tts_alignment_aggregate_oracle.rs)
directly constructs and calls the unchanged complete original pipecat-core
and pipecat-text crates. It records actual timed events, original Frame
payloads/metadata, original anchor references, exact float bits, snapshots,
errors, and actual allocation counters. It contains no replacement alignment
algorithm. Real Frame probes normalize process-specific counter bases for
comparison; native code still issues every corresponding identity itself.

The original build is pinned to Rust 1.99.1 and the unchanged Cargo.lock.
Every resolved dependency is checked before the locked offline build.
The builder binds all 99 original source files, its bridge, builder and
independent corpus, and the original shared library. The Actions envelope
additionally binds all 103 source files to actual Git blobs and verifies all
13 artifact members.

The actual original run is
[49475021843](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49475021843),
job 152304381626, artifact 16851015440, at commit
12d17b9b98ba397fa2920ea8a17383e087be6ce4 and tree
b566d59438fb7dd397997a8796a065ee8cb5156a.
The retained fixture SHA-256 is
75e886bcce900fb2c674687ed568784a98bd717c1e0d80ec1322cabd6cdb5b5d.
The observations digest is
07ce23676c90511440e6a27d31c827e6ae1a797313ec04fe00e88e3eb00f5eba.

The 575 traces contain 558 successful constructions, 17 construction errors,
7547 executed operations and 1086 operation errors, with no input transport
errors. They observe 6434 original timed events, 5237 emitted Frames and
5238 actual Frame allocations. Native successful batches publish 6432
matching events and all 5237 matching Frames. The other two events belong
to the original mapper-error batch retained in the oracle witness; that
batch is not published by the transactional native API. Its partial
allocation is still counted and preserved, giving the same 5238 final
allocations.

## Actual qualification and compiler boundary

The final source-bound fresh run passed **9 tests in 58.664 seconds**. It
compared all **575 retained traces** and executed **1,152 fresh original
transport calls**, including the extra exact-1-MiB finish comparison. The
independent retained-only run passed **9 tests in 65.391 seconds** with no
live Rust calls. Each run made **17,247 main test-driver native calls**;
the allocator observer below separately measured its native calls.

[evidence/tts_alignment_aggregate_native.json.gz](evidence/tts_alignment_aggregate_native.json.gz)
retains both complete process logs, the actual recorder source, the native
and original receipts, and before/after identities for **141 source files**.
The final evidence SHA-256 is
12fd2477d95068c2ec15852374163b64356c9c49624bb1693ed1fb42c40237c8.
The final generation check and fresh native rebuild both passed. Earlier
runs preceding the complete ten-author binding and stored-length hardening
are not used to qualify this final source.

The test-only allocator interposer observes genuine native calloc/free
calls and refuses each successive allocation in 18 operation paths.
It executes 252 native calls, including 234 injected allocation failures,
with peak 16 live private owners. All owners are freed, every freed owner
is fully zero, and every allocation refusal preserves all caller bytes.
A deliberate dirty-free positive control proves the observer detects an
uncleared allocation.

The remaining controls cover constructor/state/output capacities,
exact 1 MiB storage, original success outside selected native work bounds,
shared native identity across simultaneous contexts, anchor retirement,
each 1..7 byte pointer alignment, adjacent borrows, every foreign guard,
poison outside string spans, invalid UTF-8, corrupted state relationships,
retained observation/source/input mutations, and actual dynamic imports.

The fixed tts_alignment_aggregate_v1 composition profile verifies four
unchanged closed source units plus the generated open driver under the
pinned frontend's existing per-unit limits. The plan binds all ten author inputs, including the segment-map and compact
bank source files read to obtain dependency signatures. Only the bound
stdlib composer is executed by the profile loader. It resolves unique direct calls,
rejects unresolved calls, incompatible definitions and indirect calls,
rejects recursion in the reachable closure, retains the statically
reachable exact dependency function bodies, and uses the public Core patch
and verification interfaces after each composition step. No prebuilt Core,
host runtimecall, altered compiler limit, or foreign business implementation
is accepted.

The final driver has **56 functions**, **5,898 assembly lines**, and
**267,916 source bytes**. The actual verified closure contains **195
functions**, **14,033 operations**, **245,251 structural nodes**, and
**2,362,290 canonical Core bytes**. Its maximum block parameter count is
**25**. Each assembly unit retains the original 1 MiB, 16,384-line and
256-function admission limits; the existing whole-Core structural ceiling
remains **262,144 nodes**. The emitted shared object is **1,313,992 bytes**.
Its Core SHA-256 is
9d1e50e7cee56c5fce0aa5c9cd2f0275bc397ed80465752ff776d3cf2061bbc8,
and its shared-object SHA-256 is
61e6528f71912a3fd4b44bbdafc6bf416d92573a085538703dcfae903a5cda2b.

The only undefined ELF imports are abort, calloc, free, memcpy, memmove,
and memset. The production receipt records direct HIA machine code with no
C, Rust, LLVM, assembler or interpreter fallback. The external system linker
is still used. The compiler is the pinned hosted toolchain; this module is
not qualified for the 128-function/16-block-parameter cold path, and no cold
compiler replay is claimed.

To reproduce the frozen generation, native build and fresh comparison:

    python3 -B hia/text/generate_tts_alignment_aggregate.py --hepta "$PIPECAT_HEPTA_ROOT" --check
    python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" --module text/tts_alignment_aggregate --kind shared --output /new/native/tree --jobs 1
    PIPECAT_HIA_BUILD_DIR=/new/native/tree PIPECAT_TTS_AGGREGATE_ORACLE=/verified/oracle/libtts_alignment_aggregate_original.so python3 -B -m unittest discover -s hia/tests -p test_tts_alignment_aggregate_native.py -v

Omit PIPECAT_TTS_AGGREGATE_ORACLE for the retained-only suite. A missing or
mismatched retained fixture fails explicitly; no Python behavior substitutes
for original execution or native output.

## Independent build-profile controls

Root executed all eight fixed-profile source and loader controls on the final
10-author plan and repaired HIA: **8 passed in 1.535 seconds**. They bind every
source, ABI and author byte; reject malformed plans, dependency misuse, symlinks,
shadowed authors and stale libraries; and load the qualified prebuilt library
without importing a compiler. Comparing the published and proposed builders on
all **102 existing modules** produced identical material and input records. These
controls and their complete log are included in the qualification evidence.
