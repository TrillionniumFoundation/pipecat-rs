# Native public multi-context AggregatedFrameSequencer

`text/aggregated_sequencer` implements the complete public lifecycle in
`rust/crates/pipecat-text/src/aggregated_frame_sequencer.rs`: construction,
generation and pending/live counts, opening contexts, spoken and skipped
registration, provider words, context close, and interruption. All routing,
matching, queue ordering, identity issuance, completion, and retirement execute
in native HIA. The Python files author the program or transport test bytes.

This module preserves multiple simultaneous contexts and multiple sequencer
instances. It does not substitute the separately qualified single-context TTS
alignment owner for the public sequencer. Private checkpoint helpers and the
original Rust async/process integration are outside this module. Text completion
still does not acknowledge physical playback.

## Original behavior retained

The global registration queue retains completed slots belonging to another
context while an earlier incomplete slot blocks its front. Context close only
finishes that context; a skipped slot can retain an already closed context ID
until an earlier context releases it. Skipped events inherit the PTS of the
operation that releases them, including a present zero. Immediate skipped
registration emits an absent PTS. Arbitrary unmatched words do not complete
pending text. A word only resynchronizes when the next incomplete slot of its
own context matches; merged overflow continues through that context's slots.

Append intent and spacing remain metadata. Source text, source byte spans,
suppression, provider/resynchronization/unreported evidence, display position,
raw position, empty strings, and absent options preserve the qualified tracker
semantics. Initially complete empty or punctuation trackers still enter a
registered slot with the original `complete = false` bookkeeping value until
processed or closed.

Context error order is owner, generation, then liveness. Context capacity is
checked before context serial exhaustion. Spoken registration checks slot and
pending-byte budgets before alignment construction; skipped registration first
checks the individual text lengths. Segment identity is consumed only after
successful alignment construction. Interruption increments generation with a
checked add, drops every context and slot, and retains the next context and
segment serials. Generation exhaustion preserves the complete pending state.

An original semantic error does not automatically cancel this public sequencer.
The native driver preserves any intermediate state reached by that original
operation and withholds the operation's result and partial event vector. Native
allocation, transport, capacity, and physical-profile failures roll back the
entire operation. The separate TTS owner has its own original cancellation
policy; it is not applied here.

## Shared identity and persistent storage

Each instance borrows two caller-owned buffers: an opaque sequencer state and an
opaque `word_completion_bank`. Inactive trackers occupy only their compact used
records; the module does not allocate 256 fixed full-sized tracker/map pairs.
An active tracker is restored into the unchanged qualified 135,424-byte tracker
and 528,672-byte map layouts inside private workspace.

All native sequencers and Frame mappers in a process must share the same
serialized 80-byte `tts_frame_identity` owner. Initialize it once with the
qualified native initializer. Do not clone, concurrently mutate, reset, or
replace it with another independently initialized owner. Construction calls
the native checked owner issuer and consumes one sequencer owner serial. It
does not change Frame IDs or any of the four Frame name counters. Native context
and segment IDs are `(sequencer_owner, generation, local_serial)`; they are
produced by HIA, never by a host counter. This explicit serialized contract does
not claim that independent identity buffers provide process-global uniqueness.

The original defaults are unchanged: 32 contexts, 256 slots, 1,048,576 pending
text bytes, and alignment limits `[65536,4096,4096,4096,4000000,3]`. The original
configured values remain in the state. Larger counts are admitted when actual
bytes fit; qualification executes 33 contexts and 258 pending slots with an
explicit 64/512 configuration.

The additional native persistent profile is
`state.used + bank.used + 80 <= 1048576`. It measures real compact bytes,
including bookkeeping and last-completion data, rather than the original
pending text metric. Each borrowed extent and each private event/pool workspace
is independently at most 1 MiB. The frozen tracker/map physical limits are
65,536 bytes per text, 4,096 tokens/segments/word bytes, 4,000,000 diff work,
and bounded lookahead. Larger original configured limits remain recorded;
operations requiring greater physical capacity return the explicit native
profile error. In particular an otherwise legal 4,097-byte word returns that
profile error even when it would only become an unmatched event. These refusals
are additional implementation bounds, not original Rust errors.

The event workspace holds at most 3,640 288-byte rows and a separate 1 MiB
string pool. A large configured queue may fit persistent storage yet require
more output space during one operation; that operation then fails atomically
with the profile error. Interruption and explicit retirement remain available.

Construction initializes only the 256-byte state header and 32-byte empty bank
header. It is for unused or already cleared caller storage and does not erase
old records in a reused allocation. Retire an existing instance with `clear`
before reusing its storage. Clear validates structural bounds, erases both used
prefixes, invalidates those two owners, and leaves the shared identity untouched.
It does not allocate. Ordinary shrinking operations also erase retired bytes;
bytes beyond the prior used prefix remain outside the module's ownership.

## Public ABI

All fields are little-endian unsigned 64-bit words unless explicitly identified
as UTF-8 bytes. Buffers may be unaligned. The borrowed wrapper returns a 64-bit
value: the high 32 bits contain the standard foreign ABI refusal and the low
32 bits contain the native status. Success is zero. Foreign extent, null,
address-overflow, and mutable-alias checks precede Core execution.

| Export | Borrowed parameters in order | Result |
|---|---|---|
| `pc_aggregated_sequencer_new` | request read, shared identity mutable, state mutable, bank mutable | Initializes one native instance |
| `pc_aggregated_sequencer_step` | state mutable, bank mutable, shared identity read, request read, event rows mutable, pool mutable, result mutable | Executes one public mutation |
| `pc_aggregated_sequencer_snapshot` | state read, bank read, shared identity read, output mutable | Reads all four original getters and native state accounting |
| `pc_aggregated_sequencer_clear` | state mutable, bank mutable | Erases used storage without issuing identities |

The closure also exports the unchanged identity initializer and validator.
Snapshot validates the complete compact state, using two temporary owners when
tracked records exist. Thus allocation failure while validating a snapshot is
an explicit native infrastructure refusal; the original four Rust getters are
infallible.

### Request packet

Every request has a 160-byte header, magic `0x31515141`, exact borrowed byte
length at offset 8, version 1 at 16, and operation at 24. Operations are new 0,
open 1, spoken 2, skipped 3, word 4, close 5, and interrupt 6. Constructor
generation is at 32; its nine original limits occupy 64 through 128.

For context operations, the owner/generation/serial are at 32/40/48. Word and
close PTS are at 56. Offset 64 holds open's append boolean or spoken/word's
spacing boolean. Skipped destination presence is at 72. Three `(offset,length)`
UTF-8 spans start at 80, 96, and 112: spoken uses TTS/display/LLM; skipped uses
text/raw text/destination; word uses the first span. Absence and an empty string
are distinct. Every unused field must be zero and booleans are 0 or 1. Nonempty
strings start after the header and must individually fit the packet and be
valid UTF-8. Unreferenced padding is opaque and may contain non-UTF-8 bytes.

### State and bank

State magic is `0x31534741`; offset 8 is the used prefix and 16 is version 1.
Offsets 24/32/40/48 hold owner, generation, next context, and next segment.
Offsets 56/64/72 hold live contexts, pending slots, and original pending text
bytes; offset 80 is the first slot. The nine original limits occupy 96–160;
reserved header words are zero. Sorted 16-byte context records contain serial
and append intent. Variable slot records use a 96-byte header followed only by
skipped strings. Tracked payloads live in the compact bank under segment serial.
The exact field tables are in `aggregated_sequencer_layout.py`.

Admission checks all counts, ordering, checked ranges, byte sums, individual
skipped-string UTF-8 boundaries, slot/context relations, unique bank keys,
tracker/map canonical validity, original generation, independent LLM flag,
effective limits, text lengths, completion bookkeeping, and absence of orphan
bank records. Stored strings are not accepted merely because their concatenation
is valid UTF-8.

### Output packets

The event header is 64 bytes with magic `0x31455341`, used bytes at 8, row count
at 16, row width 288 at 24, used pool bytes at 32, version 1 at 40, and zero
reserved words. All string spans reference that operation's caller-owned pool.

| Event row offsets | Meaning |
|---|---|
| 0 | Kind: word 0, unreported 1, skipped 2, unmatched 3 |
| 8/16/24 | Context owner/generation/serial |
| 32; 40/48/56 | Segment presence; owner/generation/serial |
| 64/72 | PTS presence/value |
| 80/88 | Append and spacing booleans |
| 96/104/112 | Complete, suppression, evidence ordinal |
| 120/128/136 | Completion generation, display position, raw position |
| 144/152/160 | Source span presence/start/end |
| 168/176/184/192 | Word, overflow, source, destination option presence |
| 200/216/232/248 | Four `(offset,length)` string spans |
| 264–287 | Zero reserved bytes |

Evidence ordinals are ProviderReport 0, Resynchronized 1,
UnreportedRemainder 2, AlreadyComplete 3. Skipped uses word/source spans for its
text/raw text. The result header is 64 bytes, magic `0x31525341`, used size 64,
version 1, operation at 24, returned ID at 32/40/48, and new interruption
generation at 56. The 128-byte snapshot uses magic `0x314f5341`, reproduces
state fields 24–72, and stores state/bank used sizes at 80/88. Reserved words and
nonapplicable result fields are zero. Successful calls write only used output
prefixes; every error leaves all three external result buffers unchanged.

## Status categories and transactions

| Native low word | Meaning |
|---|---|
| `0x80001b01`–`07` | Packet, UTF-8, persistent state, capacity, allocation, physical profile, shared identity |
| `0x80001b10` | Original InvalidLimits |
| `0x80001b11`–`15` | Original text bytes, tokens, segments, word bytes, diff work limits |
| `0x80001b16` / `17` | Original InvalidSegments / UnalignedLlmText |
| `0x80001b18`–`1b` | Original StaleGeneration, UnknownContext, ContextClosed, IdentityExhausted |
| `0x80001b1c`–`1e` | Original contexts, slots, pending text bytes limits |

Mutations run in seven private owners for state, bank, restored tracker, restored
map, work, events, and pool. Whole-state admission's two owners are retired
before that transaction. Qualified tracker operations temporarily add up to
five more owners. Capacity and combined persistent-byte checks occur before
publishing. All loans end before full owner erasure and release. No operation
stores a temporary pointer or borrow in persistent state or output.

Actual allocation instrumentation observes malloc/calloc/free around only the
native invocation. It exercises 24 paths, every one of 194 reachable allocation
failures, 221 instrumented calls, a peak of 12 simultaneous owners, six calls
with no allocation, and a positive dirty-free control. Every forced failure
retains all external bytes; observed releases leave zero live or dirty owners.
The C observer has no sequencing or alignment implementation.

## Checked composition and evidence

The ordinary combined source would exceed the unchanged 16,384-line parse-unit
limit. Fixed profile `aggregated_sequencer_v1` uses three independently checked
closed source units: UTF-8, the existing tracker bank, and shared Frame identity.
The 39-function author unit remains an ordinary bounded HIA document. Its
definitions enter the public checked-Core patch API in dependency order, at
most 64 additions per patch. Every complete intermediate program and the final
program are verified. No dependency body is rewritten, no arbitrary prebuilt
Core is accepted, and all source, ABI, author, plan, export, and callee identities
are bound in the composition material.

The actual closure is 133 functions, 181,986 Core nodes, 1,772,164 canonical
bytes, and at most 17 block parameters. The canonical Core SHA-256 is
`4bb11adc0764c196461934c11f42fb19c05cc2e253a8155f634d81ee9408617d`.
It fits the pinned hosted compiler's 256-function and 262,144-node gates.
This is direct emitted native code using a hosted checked composition driver;
it is not a native module graph or cold self-host claim. In particular 133
functions exceed the separate cold 128-function profile. No compiler limit was
changed. The runtime loader remains the existing source-bound loader.

The frozen original oracle calls both unchanged complete crates and all public
sequencer methods. Its 454 traces include every one of the 16 upstream public
sequencer contracts, default context/slot boundaries, independently constructed
foreign IDs, stale and closed IDs, serial/generation boundaries, Unicode,
markup, alignment provenance, skipped options, and 288 seeded multi-instance
lifecycles. It only acquires private Rust IDs through original public methods;
observation normalizes issuing-instance identity using actual opaque equality.

The original runs on ai395 and GitHub Actions both produced identical complete
observations. CI run `49496268078`, job `152374983399`, commit
`dcdcea09d763341433e395e817e4b63c19023b79` independently built Rust 1.99.1 with
locked dependencies. The downloaded 1,202,395-byte ZIP has SHA-256
`c8be51aaee124b613e7a67ff37289b3804227d018a605815bbf3ee515b1d305c`.
All 102 actual build-input bindings plus one workflow provenance binding match
that Git tree; all 13 artifact hashes were checked. Both recovered original
libraries were loaded and all 454 traces freshly replayed, 908 original FFI
calls per library. The shared observation digest is
`9f7498690af52aa7c492d91ea82188dc3d9212c1b949a3212a9bd302e52f45e6`.

The native trace test checks all 757 constructors, 11,103 operations, 3,280
original semantic errors, 2,960 emitted events, 21,045 snapshots, complete ID
inventories, and shared counter preservation through 33,359 native calls. Nine
qualification tests also cover output and persistent capacities, malformed
state/UTF-8, foreign guards and all nonzero byte alignments, retained evidence
mutation controls, checked identity exhaustion, erased retirement, allocator
faults, exact 1 MiB persistent accounting, larger configured counts, and
deterministic authoring/direct-code claims. The retained fixture is actual
original Rust output; missing or mismatched evidence fails the test.

Run the checked build and native tests with the pinned compiler and the usual
`PIPECAT_HIA_BUILD_DIR`/`PIPECAT_HEPTA_ROOT` environment variables. Set
`PIPECAT_AGGREGATED_SEQUENCER_ORACLE` to either verified original shared library
to require fresh original execution during the native trace test. Omit only
that optional path to replay the same source-bound retained observations.

The compact qualification receipt and complete logs are retained in
`docs/evidence/aggregated_sequencer_native.json.gz`. They contain no native or
Rust runtime fallback and do not claim that unrelated repository migration
blockers have been closed.
