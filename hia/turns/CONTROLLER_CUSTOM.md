# Native controller with complete ordered start and stop lists

`controller_custom.hia` implements the synchronous original
[`UserTurnController`](../../rust/crates/pipecat-turns/src/controller.rs)
with `start_strategies: Some(...)` and `stop_strategies: Some(...)`.
It combines all five start kinds with all four stop kinds, including ordered
deferred decisions, correlated inference completion, the silent-turn watchdog,
metadata, model completion, realtime mode, reset, cleanup, and explicit finish.

The already published default controller and
[custom-start/default-stop profile](CONTROLLER_START.md) remain separate and
unchanged. This profile does not switch between Some and None at runtime.
Strategy replacement, context/history mutation, actual acoustic or external
inference execution, concurrent scheduling, and the async pipeline remain
outside its boundary. An InferenceRequested event preserves the original
out-of-band verdict request; it does not itself authorize a conversational LLM
call or commit text to history.

## Native implementation

All decisions, state updates, Unicode Wake matching, request allocation and
completion admission execute as directly compiled HIA. There are no hosted
Rust, C, Python, regex, or model callbacks.

The generated 12,142-line module combines the reachable native closure from
`controller_start.hia` and `core/turn_stop.hia` with the authored
`controller_custom.hia.in` integration. `generate_controller_custom.py`
checks the pinned compiler's source size and line limits. It makes these
explicit adaptations to copied helpers:

- The default/custom-start physical-frame dispatcher carries the stop state
  through its existing control edges and obtains proposed-stop resolution
  from the explicit stop list.
- The native stop engine's internal request descriptor becomes a mutable
  caller-owned scratch descriptor. SSA propagation changes each carried
  descriptor consistently and replaces request reads with the matching
  native mutable-buffer load. No sub-buffer or pointer is fabricated.
- The stop engine receives already computed native text traits in place of
  its text descriptor. The controller validates transcript UTF-8 before any
  mutation and supplies those traits. Nontranscript frames use zero traits
  and ignore unused text bytes, as the original frame semantics require.

The stop detector algorithms, ordering, and original per-detector states
remain those of the published native engine. Request formatting, activation,
stopping, inference identity, lifecycle, and event composition execute in HIA.
The test suite checks the generated module byte for byte and validates
direct-machine-code compiler receipts.

## Ownership and bounded domain

The caller owns four persistent buffers:

| Buffer | Capacity and initialization |
| --- | --- |
| Controller `state` | At least 144 bytes; initialize with `pc_cc_init` or `pc_cc_init_default` |
| Ordered `starts` | Initialize first through the [full-start API](FULL_START.md) |
| Ordered `stops` | Initialize first through the [four-kind stop API](../core/turn_stop.md) |
| Shared request `counter` | At least 16 bytes; initialize independently through `pc_cc_counter_init` |

Binding a controller validates and resets both supplied policy runtimes,
preserves their current list/configuration, and configures the stop engine
with the controller's STT and VAD-stop durations. It does not touch the request
counter. An empty start list disables implicit starts. An empty stop list
leaves the watchdog and explicit terminal boundaries.

Both strategy engines retain their published zero-through-64 policy limits.
The start arena permits at most 64 total Wake phrases and reproduces its
documented pinned regex/Unicode constructor admission. The stop arena has
`64 + 160 * policy_count` bytes. Its policy kinds are 0 SpeechTimeout,
1 TurnAnalyzer, 2 External, and 3 ExternalCompletion. ExternalCompletion cannot
be deferred. The initialization APIs and wire configurations are unchanged.

The controller configuration is exactly the five little-endian u64 words
documented for the [default controller](README.md#configuration), with defaults
`[600000000, 0, 200000000, 5000000000, 11]`. Custom lists control start and stop
resolution independently of the default configuration's resolve-proposals bit.
The global interruption flag still masks a starting policy's interruption
request.

All calls sharing a controller, its policies, or a counter must be serialized.
No state owns a heap pointer. Extents remain fixed after initialization, and
buffers used together must be disjoint. Once bound, use joint controller
operations for mutation; advancing a child independently can violate the
parent/child invariants.

### Shared request identity

The original source allocates IDs from a process-wide atomic u64 counter.
This native synchronous boundary uses an explicit shared counter with the same
fetch-then-increment, wrapping behavior. Initialize it to 1 for a new identity
domain and share it across every controller in that domain. Caller serialization
provides the total allocation order. Native concurrent atomic allocation is
not claimed.

The counter contains magic bytes `HIAREQ01` and the next little-endian u64 ID.
Initialization accepts a caller-supplied seed so deterministic replay can
reproduce a known allocator state. Do not reseed or substitute counters while
requests from the identity domain remain live. ID zero is valid after wrap.
Each controller stores an independent presence flag, so zero is never
misinterpreted as no request.

A deferred detector can consume an ID even when a later immediate detector
suppresses its event in the same batch. Reset, cleanup, finish, and successful
completion do not rewind the shared counter. The ABI does not bind a buffer
address to a permanent identity domain; correct counter sharing and lifetime
remain the caller's responsibility.

### Controller state

The first 112 bytes retain the
[default-controller layout](README.md#state-layout). Four additional
little-endian u64 words are:

| Byte offset | Field |
| --- | --- |
| 112 | Magic bytes `HIACTLR2` |
| 120 | Pending inference request present, 0 or 1 |
| 128 | Pending request ID; meaningful when present |
| 136 | Reserved zero |

Joint validation checks all three initialized state profiles, the extension,
child clocks no later than the parent clock, parent/stop active and speaking
agreement, and matching STT/VAD configuration. A pending request requires an
active silent turn. Opaque state is not authenticated against deliberately
rewritten values that preserve every accepted invariant.

Normally the clocks agree. Cleanup retains parent and stop time while resetting
start time to zero. An accepted correlated completion can advance only parent
time before stopping, leaving both child clocks earlier. These are valid source
states, and validation permits them.

## Borrowed ABI and operations

Each `readbuf` or `mutbuf` lowers to a pointer and u64 byte length. Each range
is at most 1 MiB. Mutable ranges must be disjoint from every other nonempty
range in the same call. Unaligned buffers are supported.

Returns are packed u64 values: ABI status in the high 32 bits, core result in
the low 32 bits. Check the high word first. ABI statuses are 0 success,
1 oversized extent, 2 null nonempty range, 3 pointer/extent overflow,
4 overlapping mutable ranges.

Except for counter operations, each function begins with
`state: mutbuf, starts: mutbuf, stops: mutbuf`:

| Function | Remaining arguments | Successful core result |
| --- | --- | --- |
| `pc_cc_init` | Configuration `readbuf` | 0 |
| `pc_cc_init_default` | None | 0 |
| `pc_cc_process` | Counter `mutbuf`, kind u32, text `readbuf`, now u64, argument u64, delivery delay u64, events `mutbuf`, work `mutbuf`, decisions `mutbuf` | 0 |
| `pc_cc_advance` | Counter, now u64, events, work, decisions | 0 |
| `pc_cc_mark_model_complete` | Counter, now u64, events, work, decisions | 0 |
| `pc_cc_finish` | Emit-speaking bool, reason u32, events `mutbuf` | 0 |
| `pc_cc_complete_inference` | Request ID u64, now u64, events `mutbuf` | 0 |
| `pc_cc_reset` | None | 0 |
| `pc_cc_cleanup` | None | 0 |
| `pc_cc_apply_realtime_mode` | None | 0 |
| `pc_cc_configure_model_gate` | None | 0 |
| `pc_cc_state_flags` | None | Default-controller flag word |
| `pc_cc_resolves_proposals` | None | Bit 0 start resolution; bit 1 stop resolution |
| `pc_cc_pending_inference` | Output `mutbuf`, at least 16 bytes | 0 |
| `pc_cc_deadline` | Output `mutbuf`, at least 16 bytes | 0 |
| `pc_cc_phrase` | Current strategy index u32, phrase index u32, output `mutbuf` | Original phrase bytes copied |

`pc_cc_counter_init(counter: mutbuf, next: u64)` initializes only the counter.
`pc_cc_counter_value(counter: mutbuf, output: mutbuf)` writes its next ID to
the first eight output bytes. Both return core zero on success.

Process, advance, and model completion require **4,360 event bytes**,
**1,568 work bytes**, and **2,112 decision-scratch bytes**. Finish and correlated
completion require the same event capacity without scratch. Process uses the
maximum eight borrowed ranges supported by this compiler ABI.

Work first carries Wake events and is then reused for the internal 64-byte
stop request. Decision scratch carries the bounded stop-engine response.
Their contents within those capacities are unspecified after success. Bytes
beyond the documented capacities remain unchanged.

Pending queries write two u64 words: presence and ID, with zero ID when absent.
Deadline queries write presence and earliest deadline, zero when absent.
A present `UINT64_MAX` remains valid. Both queries leave all three states
unchanged and preserve output bytes beyond 16.

A deadline includes active Wake gates even while the user is speaking. When the
parent is active and silent, it also includes the minimum useful stop-policy
deadline and watchdog. Default speech/STT/external-stop policy is not applied
alongside an explicit stop list.

## Frames and events

Input kinds 0–15 use the same normalization as the
[custom-start controller](CONTROLLER_START.md#input-events): ordinary,
VAD start/stop, adopted and proposed boundaries, final and interim transcripts,
STT metadata, detailed VAD stop, bot speaking boundaries, and keepalives.
Kind **16** represents the original legacy `UserTurnInferenceCompleted` frame.
It is an explicit uncorrelated completion input and remains distinct from the
request-ID admission method.

Only kinds 7–9 validate UTF-8 text. Other frames ignore text bytes. Detailed
transcription and VAD-start variants normalize to their existing family kind.
Metadata duration bounds and physical-end-of-speech delivery-delay adaptation
are unchanged: runtime updates accept at most one day, and delivery delay
clamps to one day.

The event buffer starts with a little-endian u64 count, followed by at most
136 records of **four** little-endian u64 words:

| Kind | Word 1 | Word 2 | Word 3 |
| --- | --- | --- | --- |
| 1 ResetAggregation | 0 | 0 | 0 |
| 2 WakePhraseDetected | Current start strategy index | Phrase index | 0 |
| 3 WakePhraseTimeout | Current start strategy index | 0 | 0 |
| 4 Started | Emit-speaking 0/1 | Interruption requested 0/1 | 0 |
| 5 Stopped | Emit-speaking 0/1 | Stop reason | 0 |
| 6 InferenceRequested | Request ID | Stop strategy index | Stop reason |

Reasons retain IDs 1 SpeechTimeout, 2 ModelCompletion, 3 External,
4 ExternalCompletion, 5 Watchdog, 6 SessionEnd, and 7 Muted.
The fixed capacity conservatively covers two 64-gate expiry passes, detection,
aggregation reset, start, inference request, and stop. Successful calls write
the count and emitted records; other event bytes remain untouched.

### Preserved phase order

For a frame, the controller first retains monotonic time. VAD start, adopted
start, proposed start, and every final/interim transcription invalidate the
pending inference request, including empty transcripts.

It then processes ordered starts, appends Wake events and any aggregation reset,
and activates an idle turn. Activation notifies start policies and resets/starts
all stop policies before the frame's physical observations are processed.
Repeated proposals during an already-active turn do not repeat activation.

After physical speech, text, and metadata observations, the controller configures
the stop engine with current STT/VAD values, processes the frame through it,
and applies its ordered decisions. The final advance pass emits Wake expiry,
advances stop policies, applies that batch, and checks the watchdog. Explicit
stop lists replace the default silence and external-stop finalizers.

For each stop-decision batch, an active silent turn accepts only the first
deferred request when no request is pending. Allocation refreshes the watchdog.
A later immediate decision removes inference notifications created by that
same batch, clears the request, and finishes the turn. Already allocated IDs
remain consumed. A request notification from an earlier batch is not removed;
for example, a zero watchdog can produce InferenceRequested followed by
Stopped in one call.

Model completion has its own original order: it first marks and advances the
stop analyzer, applies its decisions, then runs the normal Wake/stop/watchdog
advance. Thus a model stop can precede Wake expiry, while an ordinary advance
emits Wake expiry before a policy stop.

`pc_cc_complete_inference` accepts only the current pending ID while silent
and only when ExternalCompletion exists. Accepted completion retains the
maximum parent time and finishes with ExternalCompletion. A mismatched,
invalidated, repeated, or unsupported verdict returns an empty event list
without advancing any clock, expiring Wake, refreshing the watchdog, or
mutating runtime state.

## Lifecycle and failure behavior

Finish clears the pending request, resets stop runtime while retaining its
clock, clears the parent turn, and notifies start policies only for a real
active-to-inactive transition. It may close audible speech. It does not
advance Wake deadlines.

Cleanup follows the original method: it discards the internal SessionEnd stop
event and resets start runtime. Parent and stop time remain. Reset constructs
a new logical session with all three clocks zero while retaining current
configuration, lists, and realtime changes. Neither operation changes the
shared allocator.

Realtime mode clears the parent's wait-for-transcript and start-on-transcription
bits, removes Transcription start policies, and disables transcript waits on
every applicable stop policy. Runtime state and remaining Wake storage are
preserved. Reset/cleanup do not restore removed policies or previous waits.

Model-gate configuration requires an inactive turn and an explicit TurnAnalyzer
stop policy. Active-state rejection takes precedence over missing-analyzer
rejection. Success enables the parent's model-completion flag and sets its
speech timeout to zero; detector configuration is otherwise retained.

With ABI success, core errors are:

| Core result | Meaning |
| --- | --- |
| `0x80000001` | Invalid parent, start, stop, or required counter state; inconsistent joint state |
| `0x80000002` | Invalid configuration, event kind, query index, or explicit stop reason |
| `0x80000003` | Insufficient initialization, event, scratch, or query capacity |
| `0x80000004` | Invalid transcription UTF-8 |
| `0x80000005` | Model-gate configuration during an active turn |
| `0x80000006` | Model-gate configuration without a TurnAnalyzer stop policy |

All reported failures preserve every supplied state, counter, event, scratch,
and query-output byte. Admission checks occur before clocks, request invalidation,
Wake expiry, or detector mutation. Invalid constructor inputs preserve both
previously initialized policy states.

Time uses u64 nanoseconds, monotonic retention, and saturated deadline addition.
Equivalence with Rust's wider `Duration` applies while mathematical deadlines
fit this domain. The native saturation boundary is tested independently.
The caller serializes calls and supplies timestamps; this module performs no wall-clock
read or timer scheduling.

## Original Rust evidence and reproduction

The mandatory corpus contains **101 configurations, 6,674 sequence steps,
and two shared-counter interleavings with 18 additional steps**. Every event,
parent timer/flag, start runtime, stop-policy state, pending request, and next
allocator ID is checked. It covers all controller flag combinations, all stop
kinds with wait/deferred variants, all start kinds, 64-entry limits, detailed
frame families, metadata, rejected verdicts, request wrap, and lifecycle.

`build_controller_custom_oracle.py` compiles the entire original
`controller.rs` and `stop.rs`, plus the exact start prefix from
`strategies.rs`, with pinned regex dependencies. Only leading module doc
comments are converted for inclusion. Typed shells, configuration adapters,
and observation accessors surround the unchanged algorithms. A test fixture
seeds and observes the original atomic allocator; allocation and completion
code remain original.

`generate_controller_custom_golden.py` records solely from that actual Rust
library and never executes/imports HIA. The mandatory hash-bound receipt ties
the observations to original source, Cargo.lock, oracle builder/adapter,
input recorder, and pinned regex/Unicode data. Original VAD timestamp zero
selects deterministic zero delivery delay. Nonzero native delay and wider
clock saturation are checked separately without claiming deterministic
wall-clock equivalence.

The **16 default native tests run with zero skips**. They add failed-call
atomicity, all eight ABI ranges, null/oversize/overflow/alias rejection,
joint-state corruption, constructor rollback, ignored nontranscript text,
query tails, unaligned buffers, and explicit event-phase checks. Set
`PIPECAT_CONTROLLER_CUSTOM_ORACLE` to additionally replay every recorded
observation live.

From the repository root:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/hepta \
  python3 -m unittest discover -s hia/tests -p test_controller_custom_native.py -v
```

The suite builds `turns/controller_custom`, `turns/start_full`, and
`core/turn_stop`. A prebuilt `PIPECAT_HIA_BUILD_DIR` must contain all three
native modules with matching source-bound receipts.

To rebuild independent original observations:

```sh
python3 hia/tests/build_controller_custom_oracle.py \
  --rustc /path/to/rustc --sources /path/to/pinned/regex/sources \
  --output /path/to/new/custom-controller-oracle --fetch
python3 hia/tests/generate_controller_custom_golden.py \
  --oracle /path/to/new/custom-controller-oracle/libcontroller_custom_oracle.so
```

The builder requires a new or empty output directory and verifies pinned source
identities. `--fetch` populates missing dependency checkouts. To validate the
existing corpus without rewriting it, supply the resulting library through
`PIPECAT_CONTROLLER_CUSTOM_ORACLE` when running the native tests.
