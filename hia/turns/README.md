# Native HIA default turn controller

`controller.hia` ports the synchronous default-strategy path of
[`UserTurnController`](../../rust/crates/pipecat-turns/src/controller.rs).
The implementation executes directly compiled HIA. The caller owns the state,
supplies monotonic nanoseconds, delivers typed frame events, and schedules the
next call from the reported deadline. No host timer or wall-clock read occurs
inside this module.

The profile preserves the original default configuration, adopted and proposed
speaking boundaries, VAD silence floors, transcript and interim handling,
physical-end-of-speech STT budgets, model-completion gating, watchdog behavior,
explicit terminal boundaries, reset, and realtime-mode configuration. It covers
`start_strategies: None` and `stop_strategies: None`. Ordered custom strategies,
correlated external inference requests, aggregation/context updates, and async
pipeline scheduling require separate integration; this module does not claim
to implement those parts of the crate. The independent ordered stop-policy
kernel is documented in `hia/core/`.

The separate [controller/start profile](CONTROLLER_START.md) now composes all
five ordered start kinds with the original default stop controller, including
Wake gates, phase ordering, independent proposal resolvers and lifecycle. This
file continues to document the unchanged default-only module.

The separate [custom start/stop controller](CONTROLLER_CUSTOM.md) combines all
five start kinds and all four stop kinds, with native deferred request
allocation and correlated completion admission. Its explicit Some/Some profile
does not imply runtime strategy replacement or external inference execution.

## Calling convention

Every `readbuf` or `mutbuf` argument lowers to a pointer followed by a `u64`
byte length. Borrowed functions return a packed `u64`: high 32 bits are the
buffer ABI status, and low 32 bits are the function result. Check the high word
first. Status 0 permits inspecting the low word; 1 means an extent above 1 MiB,
2 a null nonempty range, 3 pointer/extent overflow, and 4 overlapping mutable
ranges. A mutable range must be disjoint from every other nonempty range in
the call. Unaligned buffers are supported. State access must be serialized by
the caller.

For example, the main entry point has this external C-compatible signature:

```c
uint64_t pc_turn_process(void *state, uint64_t state_bytes,
                         uint32_t kind,
                         const void *text, uint64_t text_bytes,
                         uint64_t now_ns, uint64_t argument_ns,
                         uint64_t delivery_delay_ns);
```

| HIA function | Arguments after the state buffer | Successful low word |
| --- | --- | --- |
| `pc_turn_init` | Configuration `readbuf` | 0 |
| `pc_turn_init_default` | None | 0 |
| `pc_turn_process` | `kind: u32`, text `readbuf`, `now: u64`, `argument: u64`, `delivery_delay: u64` | Event bits |
| `pc_turn_advance` | `now: u64` | Event bits |
| `pc_turn_mark_model_complete` | `now: u64` | Event bits |
| `pc_turn_finish` | `emit: bool`, `reason: u32` | Event bits |
| `pc_turn_reset` | None | 0 |
| `pc_turn_configure_model_gate` | None | 0 |
| `pc_turn_apply_realtime_mode` | None | 0 |
| `pc_turn_state_flags` | None | Current state flags |
| `pc_turn_deadline` | Output `mutbuf`, at least 16 bytes | 0 |

The output of `pc_turn_deadline` is two little-endian u64 words: whether a
deadline exists, then its value. A present deadline of `UINT64_MAX` is valid.
The deadline query leaves state unchanged. Bytes beyond the 16-byte result
and bytes beyond the state's 112-byte header are preserved.

The standalone borrowed helper `pc_turn_text_traits(text: readbuf)` returns
bit 0 for nonempty bytes and bit 1 for text that is nonempty after Rust Unicode
whitespace trimming. Invalid UTF-8 returns `0xffffffff`. The scalar exports
`pc_turn_whitespace(cp: u64) -> bool`,
`pc_turn_saturating_add(a: u64, b: u64) -> u64`, and
`pc_turn_saturating_sub(a: u64, b: u64) -> u64` have ordinary scalar returns.
The text helpers share the native UTF-8 algorithm verified for the ordered
stop-policy kernel, with module-specific symbol names.

### Configuration

Allocate at least 112 state bytes. `pc_turn_init` takes exactly 40 configuration
bytes: five little-endian u64 words in the order below. Initialization resets
session state and the clock; invalid inputs leave state unchanged.

| Configuration word | Default | Meaning |
| --- | --- | --- |
| 0 | 600,000,000 | Speech silence floor, ns |
| 1 | 0 | STT P99 physical-end-of-speech latency, ns |
| 2 | 200,000,000 | Silence already observed by VAD, ns |
| 3 | 5,000,000,000 | Silent-turn watchdog timeout, ns |
| 4 | 11 | Configuration bits |

Configuration bits are 1 for wait-for-transcript, 2 for start-on-transcription,
4 for resolve-proposals, 8 for enable-interruptions, and 16 for require-model-
completion. Other bits are invalid. Initial timeout fields accept any u64.
Runtime STT and detailed VAD metadata updates accept at most one day, matching
the original `valid_duration` bound after converting seconds to nanoseconds.

`pc_turn_configure_model_gate` requires an idle turn; it enables model gating
and changes the speech timeout to zero. `pc_turn_apply_realtime_mode` disables
wait-for-transcript and start-on-transcription while preserving other flags.
`reset` preserves current configuration, including metadata updates, and
resets the monotonic clock to zero. `finish` preserves the current clock and
configuration while clearing the current turn, including speaking state.
`finish(false, 6)` provides the default controller's cleanup behavior.

### Input events

| Kind | Source frame or operation | Payload |
| --- | --- | --- |
| 0 | Ordinary frame / clock advance | None |
| 1 | Legacy or detailed VAD started | None |
| 2 | Legacy VAD stopped | `delivery_delay` |
| 3 | Already-announced user started | None |
| 4 | Already-announced user stopped | None |
| 5 | Proposed user started | None |
| 6 | Proposed user stopped | None |
| 7 | Transcription, `finalized: false` | UTF-8 text |
| 8 | Transcription, `finalized: true` | UTF-8 text |
| 9 | Interim transcription | UTF-8 text |
| 10 | STT metadata | `argument` = P99 latency, ns |
| 11 | Detailed VAD stopped | `argument` = observed stop duration, ns; `delivery_delay` |

Transcription variants include their detailed Rust equivalents. Only kinds
7–9 decode text. Blank Unicode-whitespace text still advances the clock, but
does not start a turn or refresh activity. Invalid UTF-8 is rejected before
any state change. Unused payload arguments are ignored.

The caller converts original floating-point seconds and wall-clock timestamps
to validated nanoseconds. For VAD stop, it supplies the nonnegative elapsed
delivery delay; this module clamps it to one day, matching the original
invalid-delay fallback. Missing or nonpositive source timestamps should be
adapted to zero delay. The remaining STT budget is
`max(0, stt_timeout - vad_stop_duration - delivery_delay)` and is measured from
the physical end of speech. A finalized transcript can release its wait, but
cannot remove the independent speech-silence floor. Later interim text restores
the original safety deadline without extending that physical budget.

All calls that accept a clock retain `max(previous_now, supplied_now)`.
Deadline arithmetic saturates at `UINT64_MAX`, so this ABI is a bounded u64
nanosecond profile of Rust's larger `Duration` domain. A model completion
updates the speech deadline using the supplied verdict timestamp as the
original method does, while retaining monotonic controller time. It never
restarts the STT wait. The caller is responsible for delivering a verdict for
the current turn; this default profile has no inference request IDs.

### Output events and errors

Successful event results combine bit 0 for Started, bit 1 for that start's
emit-speaking flag, bit 2 for interruption requested, bit 3 for Stopped, and
bit 4 for that stop's emit-speaking flag. Bits 8–15 contain the stop reason.
When both start and stop occur in one call, their order is start then stop.
An adopted real start returns 1; a default VAD/transcript start returns 7.
Repeated starts of an active turn produce no second Started event.

Stop reasons are 1 SpeechTimeout, 2 ModelCompletion, 3 External,
4 ExternalCompletion, 5 Watchdog, 6 SessionEnd, and 7 Muted. Reason 4 may be
used for an explicit `finish`; the default profile does not issue deferred
external inference requests. External stop is resolved before ordinary silence
policy; watchdog is the final fallback. An ordinary timeout never closes a
speaking turn. Explicit `finish` can close one.

With ABI status zero, errors have bit 31 set:

| Low word | Meaning |
| --- | --- |
| `0x80000001` | Invalid or uninitialized state |
| `0x80000002` | Invalid configuration, event kind, or explicit stop reason |
| `0x80000003` | Insufficient state or deadline-output capacity |
| `0x80000004` | Invalid transcription UTF-8 |
| `0x80000005` | Model-gate reconfiguration attempted during an active turn |

Reported errors leave state and output unchanged. The caller can correct the
input and retry. Only initializer capacity errors use `0x80000003`; an existing
state shorter than 112 bytes is invalid state.

## State layout

The first 112 bytes are fourteen explicitly little-endian u64 words. They
contain no heap pointer or host allocation. Optional timer words are meaningful
only when their presence flag is set; cleared flags may leave stale values in
unused timer words.

| Byte offset | Field |
| --- | --- |
| 0 | Magic bytes `HIATURN1` |
| 8 / 16 / 24 / 32 | Speech / STT / VAD-stop / watchdog timeout |
| 40 | Configuration bits |
| 48 | Current monotonic time |
| 56 | State flags |
| 64 | VAD-stopped timestamp |
| 72 / 80 / 88 / 96 | Speech / STT / STT-safety / watchdog deadline |
| 104 | Reserved, must be zero |

State flags are 1 active, 2 model-complete, 4 VAD-observed, 8 speaking,
16 has-text, 32 finalized, 64 interim-pending, 128 VAD-stop-present,
256 speech-deadline-present, 512 STT-deadline-present,
1024 STT-safety-present, 2048 watchdog-present, 4096 external-stop-present,
and 8192 external-stop-emit-speaking. No other bits are accepted. State
validation checks capacity, magic, flag ranges, and the reserved word. Treat
the remaining initialized state as opaque; the API does not reconstruct
logical invariants after arbitrary caller edits.

## Native execution checks

`hia/tests/test_turns_native.py` compiles this module through the pinned direct
HIA toolchain and executes the resulting native shared object. Its original
contract sequences cover finalized and unfinalized transcripts, interim
revocation, resumed speech, VAD-only mode, no-VAD inactivity, proposed and
adopted boundaries, watchdogs, model completion, metadata, explicit finish,
reset, zero-duration boundaries, and saturated timestamps. Unicode whitespace,
malformed UTF-8, invalid states and arguments, unaligned buffers, canaries, and
unchanged output on errors are checked directly.

One hundred deterministic traces of one hundred operations compare every event
and meaningful state field with a separate field-based Python translation of
the original default controller. This model uses booleans and optional
deadlines instead of the HIA byte layout. It is an independent representation
and source-contract oracle, not execution of the Rust controller. These tests
do not establish full async pipeline or custom-policy equivalence.
