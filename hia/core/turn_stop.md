# Native ordered turn-stop policies

`turn_stop.hia` ports `UserTurnStopStrategies` from
`rust/crates/pipecat-turns/src/stop.rs`: all four policy kinds, an ordered list
of up to 64 independent states, deadlines, model-completion input, external
boundaries, reset, transcript waits and deferred decisions. UTF-8 validation
and Rust-compatible Unicode whitespace classification execute inside HIA.

The engine reports decisions. The caller owns the surrounding controller,
watchdogs, aggregate turn state, inference-request identity, text/history,
provider calls, acoustic inference and one-shot completion admission. A
policy result is not authorization to call an LLM or append a message.

## ABI and initialization

Borrowed arguments are `(pointer, byte length)` pairs. The `u64` result is
`(ABI status << 32) | Core result`; check the high half first. Core results
are 0 success, 4 invalid input/extent, 5 invalid state. Results 4/5 preserve
all state and output bytes, including the clock. All records use `u64`
little-endian words, and calls sharing state must be serialized.

Time is unsigned 64-bit nanoseconds in a caller-owned monotonic epoch. Earlier
timestamps cannot move the clock backward. Addition saturates at `u64::MAX`;
a deadline equal to that value remains distinguishable from absence. The ABI
does not represent the entire larger Rust `Duration` range. STT safety
deadline derivation from acoustic timestamps remains with the controller.

`turn_stop_init(config, state)` validates the entire configuration before
writing. Config begins with four words: policy count, STT timeout, VAD stop
duration, reserved. Then each policy supplies four words:

| Field | Value |
| --- | --- |
| 0 | Kind: 0 SpeechTimeout, 1 TurnAnalyzer, 2 External, 3 ExternalCompletion |
| 1 | Timeout, used by kinds 0 and 2 |
| 2 | Wait for transcript, 0 or 1 |
| 3 | Deferred, 0 or 1 |

Count may be 0..64. Speech/external timeouts may not exceed 86,400 seconds.
External timeout must be positive; speech timeout may be zero.
ExternalCompletion cannot be deferred. An empty list disables these detectors,
not a surrounding watchdog. `turn_stop_state_bytes(count)` returns
`(8 + 20 * count) * 8`; `turn_stop_response_bytes(count)` returns
`(8 + 4 * count) * 8`. Both return zero for count greater than 64.

## Transition request

`turn_stop_step(request, text, state, response)` takes a request of at least
64 bytes. `text` contains exact transcript bytes for Process; an empty range
suffices otherwise. Frame IDs are the stable IDs in `frame_kinds.json`.

| Request word | Meaning |
| --- | --- |
| 0 | Operation |
| 1 | Timestamp; Configure uses this word for STT timeout |
| 2 | Speaking 0/1 for Start/Process; Configure uses it for VAD stop duration |
| 3 | Frame kind for Process |
| 4 | Transcript finalized, 0/1 |
| 5 | STT safety deadline present, 0/1 |
| 6 | STT safety deadline |
| 7 | Reserved |

| Op | Action |
| --- | --- |
| 1 | Start and reset every policy state |
| 2 | Stop and reset states, retaining clock |
| 3 | Reset states and clock to zero |
| 4 | Process a frame, then advance ready detectors |
| 5 | Advance at supplied time |
| 6 | Model complete when active and silent, then advance |
| 7 | Snapshot/deadline query |
| 8 | Configure STT timeout and VAD stop duration |
| 9 | Disable transcript waits, as in realtime mode |

Only Start, Process, Advance and ModelComplete update time. Invalid UTF-8 is
rejected before Process changes state/time. Other valid frame kinds cause
the normal Advance pass without manufacturing transcript evidence.

## Response

The first eight words are: decision count, accepted time, active, speaking,
deadline-present, deadline, configuration flags, zero. Configuration flag bits
0/1/2 indicate external-stop resolution, analyzer use and external completion.
Four words per decision follow: policy index, deferred, emit-speaking, reason.
Reason IDs are 0 SpeechTimeout, 1 ModelCompletion, 2 External,
3 ExternalCompletion. Decisions are sorted by policy index. Unused response
capacity is untouched; callers must honor the count.

## Preserved semantics and tests

- Silence floors and STT safety waits remain independent, including when
  `wait_for_transcript=false`.
- External start stays latched across physical VAD silence until external
  stop; adopted boundaries suppress duplicate speaking emissions.
- An external empty final clears interim state and refreshes its timer.
  Other policies ignore Unicode-whitespace-only final evidence.
- Transcript-only analyzer fallback waits for STT and reports SpeechTimeout;
  completion after VAD stop reports ModelCompletion.
- Final evidence can re-arm a detector; advancing alone cannot re-fire a
  consumed deadline. External completion identity stays with the controller.

Native tests cover 4,500 deterministic randomized policy transitions against
an independent object model, STT/VAD boundaries, external latching, empty
final evidence, deferred decisions, all 64 policies, clock rollback,
saturation, Unicode and malformed-input atomicity.
