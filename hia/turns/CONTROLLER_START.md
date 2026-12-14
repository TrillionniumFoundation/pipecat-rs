# Native controller with complete ordered start strategies

`controller_start.hia` implements the synchronous
[`UserTurnController`](../../rust/crates/pipecat-turns/src/controller.rs)
profile with `start_strategies: Some(...)` and `stop_strategies: None`.
It composes all five original start kinds—VAD, Transcription, External,
MinWords, and WakePhrase—with the default controller's physical speech
observations, transcript waits, speech and STT deadlines, model completion,
external stop proposals, watchdog, realtime mode, and lifecycle.

This separately named profile preserves the published default controller and
standalone strategy modules. The owning pipeline supplies normalized frames
and monotonic timestamps, applies aggregation-reset and interruption requests,
and schedules calls from the reported deadline. Custom stop strategies,
correlated external inference, strategy replacement, context mutation,
callbacks, and async pipeline scheduling remain outside this profile.

## Native composition and qualification

All runtime decisions, text inspection, Unicode 16 Wake matching, state
updates, and event ordering execute as direct HIA machine code. There are no
hosted Rust, C, Python, or regex-engine callbacks. The generated module contains
10,320 lines, below the pinned compiler's 16,384-line source limit.

`generate_controller_start.py` includes the reachable function closure from
the frozen default-controller, full-start, Wake support, Unicode, and UTF-8 HIA
sources. It excludes constructor-only regex cost tables because initialization
of a complete start state uses the already published full-start module.
The authored integration is in `controller_start.hia.in`. The generator makes
four explicit, closed adaptations to copied default-controller helpers:

- Speaking and transcription observations retain their physical-state behavior
  while removing implicit default starts. The ordered policy decision owns
  activation.
- A proposed start updates physical speaking state whenever a custom start
  list exists, independently of whether that list resolves start proposals.
- Model completion updates its state and supplied verdict-time deadline before
  the wrapper advances Wake gates and evaluates stopping.

The first bullet covers two helper adaptations. All other copied HIA bodies
remain byte-for-byte source-derived. The normal test suite reproduces the
generated module and checks direct native compiler receipts.

Mandatory tests compare every event and meaningful parent/child state field
against **82 configurations and 5,559 steps recorded from actual original
Rust**. The oracle compiles the entire original `controller.rs` and
`stop.rs`, plus the exact start-strategy prefix from `strategies.rs`.
Only the leading module documentation comment is changed to permit inclusion.
Typed frame/error shells and observation accessors surround those sources;
controller and strategy algorithms are unchanged.

The corpus was generated without executing or importing HIA. Its receipt binds
the original sources, Cargo.lock, oracle adapter and builder, input recorder,
and pinned regex/Unicode dependencies. Default CI uses this mandatory corpus
with zero skipped tests. Setting `PIPECAT_CONTROLLER_START_ORACLE` adds a live
execution of the same original library for every recorded step.

The **17 native tests** also directly check failure atomicity, capacity and
alias errors, corrupted state, unaligned buffers, repeated active starts,
cleanup and realtime behavior, phase ordering, physical delivery delay,
64-gate boundaries, and native timestamp saturation. The finite corpus and
contract checks establish this bounded synchronous profile; they do not claim
async pipeline or wider Rust `Duration` equivalence.

## State ownership and initialization

The caller allocates two **disjoint** buffers:

| Buffer | Required capacity |
| --- | --- |
| Controller `state` | At least 112 bytes |
| Ordered `starts` | Capacity returned by `pc_full_start_required`, or 176 bytes for `pc_full_start_init_default` |

First initialize `starts` with the published [full-start API](FULL_START.md).
Then call `pc_cs_init` or `pc_cs_init_default` with both buffers.
Binding validates the existing start state and resets its runtime, matching
the original controller constructor's treatment of a supplied policy list.
It preserves the list and its configuration, including any Transcription
entries already removed before binding.

After binding, mutate or advance the pair only through `pc_cs_*` operations.
The caller serializes access and keeps allocated extents unchanged. Both
states contain explicit little-endian words and owned bytes, with no heap or
host pointers. Bytes beyond each initialized used extent are preserved.

The controller layout and state flags are the
[112-byte default-controller layout](README.md#state-layout); the child uses
the [full-start opaque arena](FULL_START.md#configuration-and-opaque-state).
Validation checks both existing profiles and requires child time to be no
later than controller time. Ordinarily the clocks agree. Original cleanup
retains the controller's time while resetting start-strategy time to zero;
requiring equal clocks would incorrectly reject that valid state.

Treat both initialized states as opaque. Validation does not authenticate
arbitrary caller rewrites that happen to preserve every accepted invariant.

### Controller configuration

`pc_cs_init` accepts exactly 40 configuration bytes: five little-endian u64
words. `pc_cs_init_default` installs these original defaults:

| Word | Default | Meaning |
| --- | --- | --- |
| 0 | 600,000,000 | Speech silence timeout, ns |
| 1 | 0 | STT P99 physical-end-of-speech latency, ns |
| 2 | 200,000,000 | Silence already observed by VAD, ns |
| 3 | 5,000,000,000 | Silent-turn watchdog timeout, ns |
| 4 | 11 | Configuration bits |

Bits are 1 wait-for-transcript, 2 start-on-transcription, 4 resolve-proposals,
8 enable-interruptions, and 16 require-model-completion. Other bits are invalid.
With a custom start list, that list controls activation even when the
start-on-transcription bit is set. Global interruption permission still masks
the starting policy's interruption request. Configuration resolve-proposals
controls default stop proposals; the presence of an External start policy
independently controls the start-resolution query.

Initial controller durations accept any u64. Full-start retains its documented
zero-through-64 policy bound, at most 64 total Wake phrases, original constructor
validation, and bounded Wake timeout domain. An explicitly empty start list is
valid and does not revert to implicit default starts.

## Borrowed API

Each `readbuf` or `mutbuf` lowers to a pointer followed by a u64 byte length.
Every range is limited to 1 MiB. Mutable ranges must be disjoint from every
other nonempty range in the call. Unaligned buffers are supported.

Every borrowed call returns a packed u64: the high 32 bits are ABI status and
the low 32 bits are the core result. Check ABI status first: 0 success,
1 oversized extent, 2 null nonempty range, 3 pointer/extent overflow,
4 overlapping mutable ranges. Core errors are described below.

Every function in this table begins with `state: mutbuf, starts: mutbuf`:

| Function | Remaining arguments | Successful low result |
| --- | --- | --- |
| `pc_cs_init` | Configuration `readbuf` | 0 |
| `pc_cs_init_default` | None | 0 |
| `pc_cs_process` | Kind u32, text `readbuf`, now u64, argument u64, delivery delay u64, events `mutbuf`, work `mutbuf` | 0 |
| `pc_cs_advance` | Now u64, events `mutbuf`, work `mutbuf` | 0 |
| `pc_cs_mark_model_complete` | Now u64, events `mutbuf`, work `mutbuf` | 0 |
| `pc_cs_finish` | Emit-speaking bool, reason u32, events `mutbuf` | 0 |
| `pc_cs_cleanup` | None | 0 |
| `pc_cs_reset` | None | 0 |
| `pc_cs_apply_realtime_mode` | None | 0 |
| `pc_cs_configure_model_gate` | None | 0 |
| `pc_cs_state_flags` | None | Controller state flags |
| `pc_cs_resolves_proposals` | None | Bit 0 start resolution; bit 1 stop resolution |
| `pc_cs_deadline` | Output `mutbuf`, work `mutbuf`, each at least 16 bytes | 0 |
| `pc_cs_phrase` | Current strategy index u32, phrase index u32, output `mutbuf` | Original UTF-8 bytes copied |

Process, advance, and model completion require **3,176 event bytes** and
**1,568 work bytes**. Finish also requires 3,176 event bytes, without work.
A single fixed event capacity covers both Wake-expiry passes, a detection,
aggregation reset, start, and stop. Output and scratch remain caller-owned
and may be reused between serialized calls.

The deadline query writes two little-endian u64 words: presence (0 or 1),
then the earliest controller or active Wake deadline, zero when absent.
A present `UINT64_MAX` is valid. It leaves both states unchanged and preserves
output/work bytes beyond 16. A Wake deadline remains visible while the user
is audibly speaking, even when ordinary turn termination is suppressed.

Phrase queries copy the original configured UTF-8 bytes without a NUL.
Realtime removal can change the strategy index, just as it changes the
original ordered list.

### Input events

| Kind | Normalized source frame | Payload used |
| --- | --- | --- |
| 0 | Ordinary frame | None |
| 1 | Legacy or detailed VAD started | None |
| 2 | Legacy VAD stopped | Delivery delay |
| 3 | Already-announced user started | None |
| 4 | Already-announced user stopped | None |
| 5 | Proposed user started | None |
| 6 | Proposed user stopped | None |
| 7 | Transcription, finalized false | UTF-8 text |
| 8 | Transcription, finalized true | UTF-8 text |
| 9 | Interim transcription | UTF-8 text |
| 10 | STT metadata | Argument = P99 latency, ns |
| 11 | Detailed VAD stopped | Argument = stop duration, ns; delivery delay |
| 12 | Bot started speaking | None |
| 13 | Bot stopped speaking | None |
| 14 | UserSpeaking keepalive | None |
| 15 | BotSpeaking keepalive | None |

Detailed transcription variants normalize to kinds 7–9. Only those kinds
validate text; other kinds ignore its contents. Empty or Unicode-whitespace
text may still activate a configured start policy, while the parent controller
retains its separate nonblank-text predicate. The original policies and
controller intentionally use different conditions.

Bot and speaking keepalive frames update the relevant ordered policies.
Wake keepalive does not independently refresh the controller watchdog.
Physical speech is still observed when an inactive Wake gate blocks a start,
or when the custom list is empty.

The caller converts source floating-point seconds and wall-clock timestamps
to validated nanoseconds. Runtime STT and detailed VAD metadata accept at most
one day; larger values are ignored. Nonnegative delivery delay is clamped to
one day, and is used only for VAD stop. Missing or nonpositive original
timestamps map to zero delay.

The mandatory actual-Rust corpus supplies original VAD timestamp zero, which
selects the source's deterministic zero-delay branch. Nonzero host delivery
delay is separately checked against the documented source contract, without
claiming deterministic equivalence to a wall-clock read.

### Ordered events

The event buffer begins with a little-endian u64 count and then up to
132 records of three little-endian u64 words:

| Kind | Word 1 | Word 2 |
| --- | --- | --- |
| 1 ResetAggregation | 0 | 0 |
| 2 WakePhraseDetected | Current strategy index | Phrase index |
| 3 WakePhraseTimeout | Current strategy index | 0 |
| 4 Started | Emit-speaking, 0 or 1 | Request interruption, 0 or 1 |
| 5 Stopped | Emit-speaking, 0 or 1 | Stop reason |

Reasons are 1 SpeechTimeout, 2 ModelCompletion, 3 External,
4 ExternalCompletion, 5 Watchdog, 6 SessionEnd, and 7 Muted.
ExternalCompletion is available to explicit finish; this profile does not
create correlated external inference requests.

Successful event-producing calls overwrite the count and emitted records.
Unused event bytes remain unchanged. Work bytes within the documented capacity
are scratch and unspecified after success; bytes beyond that capacity remain
unchanged.

Processing preserves the original observable order:

1. Retain the maximum controller time, then process the ordered start list.
   Its first pass emits expired Wake gates in strategy order before deciding
   whether a policy starts.
2. Append Wake events, then ResetAggregation if requested.
3. If a decision activates a previously inactive turn, notify every start
   policy and append Started. An already-active turn gets no duplicate Started
   event or repeated start notification.
4. Apply physical speech, transcript, and metadata observations from the frame
   without performing implicit default starts.
5. Advance Wake gates again, append their events, then evaluate the default
   controller's external-stop, silence/model/STT, and watchdog rules. Notify
   policies of a real stop and append Stopped.

There is no premature default turn-timeout evaluation before the incoming
frame. A frame can refresh activity before the final stop check. A single call
can produce detection, aggregation reset, Started, and Stopped in that order.

## Time, lifecycle, and atomic errors

Calls accepting a clock retain `max(previous_controller_time, supplied_time)`.
Arithmetic saturates at `UINT64_MAX`. Rust comparison applies while the
mathematical deadline fits that native u64 nanosecond domain. Saturation is an
explicit native boundary, tested separately.

Model completion preserves the physical STT budget and updates the speech
deadline from the supplied verdict timestamp, even if it predates the retained
controller clock. Wake expiration is emitted before any resulting stop.
The caller is responsible for supplying a verdict for the current turn.

`finish` closes an active turn even while speaking, emits its selected stop
reason, and preserves clocks and configuration. It does not advance Wake
expiry. `cleanup` follows the original method: it discards the internal
SessionEnd stop event, resets all start runtime, and preserves controller time
and current configuration. It therefore returns no event buffer.

`reset` resets both runtime clocks to zero and preserves current configuration
and policy list. `apply_realtime_mode` clears wait-for-transcript and
start-on-transcription, removes Transcription policies, and preserves remaining
Wake payloads and runtime. Reset and cleanup do not restore removed policies.
`configure_model_gate` requires an inactive turn; it enables the model gate
and sets the speech timeout to zero.

With ABI status zero, core errors are:

| Low word | Meaning |
| --- | --- |
| `0x80000001` | Invalid/uninitialized parent or child state, or child clock ahead of parent |
| `0x80000002` | Invalid configuration, event kind, phrase index, or stop reason |
| `0x80000003` | Insufficient initialization, event, work, or query-output capacity |
| `0x80000004` | Invalid transcription UTF-8 |
| `0x80000005` | Model-gate reconfiguration during an active turn |

All reported ABI/core failures preserve both states, event buffers, work, and
query outputs. Process validates both states, capacities, event kind, and
transcription UTF-8 before advancing clocks or expiry. Initialization validates
the child before constructing the controller and resets it only after valid
controller initialization.

## Reproduction

From the repository root, run the native suite with the pinned HIA compiler:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/hepta \
  python3 -m unittest discover -s hia/tests -p test_controller_start_native.py -v
```

The tests build both `turns/start_full` and `turns/controller_start`.
`PIPECAT_HIA_BUILD_DIR` may instead point to a tree containing both compiled
modules and matching source-bound receipts.

To rebuild independent original Rust observations:

```sh
python3 hia/tests/build_controller_start_oracle.py \
  --rustc /path/to/rustc --sources /path/to/pinned/regex/sources \
  --output /path/to/new/controller-oracle --fetch
python3 hia/tests/generate_controller_start_golden.py \
  --oracle /path/to/new/controller-oracle/libcontroller_start_oracle.so
```

The builder verifies pinned dependency commits and provenance. Its output
directory must be new or empty. The optional `--fetch` populates missing source
checkouts. The recorder rewrites the mandatory golden and its receipt only
from actual original Rust. To check the existing corpus and native module
against that library without rewriting observations, set
`PIPECAT_CONTROLLER_START_ORACLE` for the test command.

