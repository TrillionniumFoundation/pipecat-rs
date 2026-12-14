# HIA core contracts and queue state engine

These modules execute as direct HIA x86-64 machine code. `frames.hia` implements
all 179 `FrameData` classification contracts from Rust commit
`11c9927e0595ec9474fb9157ac56166313b8ac8e`. `queue.hia` implements synchronous
queue admission and removal, priorities, capacity, interruption generations,
bounded deduplication, pause/busy arbitration, close, drain accounting and
stable interruption filtering. The native tests execute both modules.

`health.hia` implements processor health generation verdicts, and
`turn_stop.hia` implements the ordered four-kind stop-policy engine described
in [turn_stop.md](turn_stop.md).

`speculation.hia` implements the eager prediction transition and admission
kernel: one inference claim, context confirmation, boundary release,
causal/health rechecks, tool-intent withdrawal and explicit retained-resource
release events. Its private ABI and integration limits are documented in
[speculation.md](speculation.md).

`pipeline_lifecycle.hia` implements [composition membership and private-owner
admission](../docs/pipeline_lifecycle.md). `lifecycle_commit.hia` adds the
[staged graceful-commit owner](../docs/lifecycle_commit.md), including reverse
descendant publication requests, actual-result acknowledgements, cleanup barriers,
first-error retention and shutdown deadlines. Actual queue publication and cleanup
still require their caller-owned effects; the owner does not manufacture them.

`composition_queue.hia` connects lifecycle publication to [actual native output
queues](../docs/composition_queue.md). One serialized HIA call performs Send
and supplies the matching lifecycle ACK from its actual result. Its explicit
disposal events still need integration with the separate
[payload arena](../docs/payload_arena.md).

This is a port of these core behaviors. It does not implement typed frame
payloads, allocation and reference counting of frames, Tokio tasks, locking,
notifications, async waits, or the complete pipeline lifecycle. A caller owns
the payload referenced by each opaque handle and serializes calls that share a
queue, registry, or epoch source. That serialization is part of this ABI.

## Frame kind ABI

`frame_kinds.json` assigns stable positive `u32` IDs to the 179 variants. These
IDs belong to this HIA ABI and are not Rust discriminants or wire type IDs.
Zero and values above 179 are invalid. Public scalar queries return
`0xffffffff` on invalid input. Existing IDs must not be renumbered when adding
new kinds.

`frame_properties(kind)` returns the following bit field:

| Bits | Meaning |
| --- | --- |
| 0–1 | Priority: 0 Start, 1 System, 2 Normal |
| 2 | Default interruptibility |
| 3 | Pipeline terminal: End, EndDetailed, Stop, Cancel, CancelDetailed |
| 4 | Control accepted by the existing sealed lifecycle predicate |
| 5 | Start or StartDetailed |
| 6 | Cancel or CancelDetailed |
| 7 | DTMF family |
| 8 | Error family |
| 9 | Ordinary Interruption |

Individual scalar queries expose each field. `frame_reverse_direction` maps
Downstream (0) to Upstream (1) and vice versa, rejecting other values.
`frame_realtime_context_update` accepts a frame kind, a boolean speculation
flag, and whether the metadata value is exactly boolean true. Only LlmContext
and non-speculative LlmContextDetailed qualify. This query does not parse
metadata, grant provenance, or authorize an inference.

## Queue ABI

All integer records below are unsigned 64-bit little-endian words. Buffers
may be unaligned. The borrowed entry ABI receives `(pointer, byte length)`
for each declared buffer. A `u64` result contains the borrowed ABI status in
the high 32 bits and the Core result in the low 32 bits. A nonzero high half
must be handled before interpreting any Core result. Sidecar `max_extent`
is an ABI bound of 1 MiB on each borrowed range, not a required allocation.

| Entry | Buffers / scalar inputs | Behavior |
| --- | --- | --- |
| `queue_state_bytes` | normal capacity, system capacity | Required queue bytes, or 0 for invalid capacity |
| `queue_init` | read request, mutable queue | Initializes one queue; capacities are request words 1 and 2 |
| `queue_registry_init` | mutable registry, at least 8,224 bytes | Initializes shared interruption registry |
| `queue_epochs_init` | mutable epoch source, at least 16 bytes | Initializes process-wide epoch allocation at 1 |
| `queue_step` | read request, mutable queue, mutable registry, mutable epoch source, mutable response | Performs one serialized transition |

Normal and system capacities must each be in 1..4096. The Start lane has one
reserved slot. The required queue allocation is
`(1048 + 6 * (1 + normal_capacity + system_capacity)) * 8` bytes. A registry
contains a bounded 512-entry identity-to-epoch map. Each queue also remembers
the most recent 512 interruption insertions and the corresponding set,
including the existing duplicate-insertion/FIFO-eviction semantics.

Initialize each registry and epoch source exactly once while no queue is
using them. Multiple queues in a lifecycle group share a registry. Independent
groups can share the same epoch source. A forwarded native interruption
retains its epoch token; pass it in request word 8. Wire decoding must create
a fresh local token rather than import a remote epoch.

### Request (96 bytes)

| Word | Meaning for Send |
| --- | --- |
| 0 | Operation |
| 1 | Opaque payload handle |
| 2 | Frame ID |
| 3 | HIA frame kind ID |
| 4 | Direction: 0 downstream, 1 upstream |
| 5 | Interruptible override: 0 false, 1 true, 2 use kind default |
| 6 | Origin generation present: 0 or 1 |
| 7 | Origin generation |
| 8 | Retained interruption epoch, or 0 for a fresh token |
| 9 | Broadcast sibling ID present: 0 or 1 |
| 10 | Broadcast sibling ID |
| 11 | Identity present for InterruptNow; unused for Send |

The ordinary interruption identity is the smaller of frame ID and present
broadcast sibling ID. `InterruptionWorker` has System priority but is not
an ordinary interruption and does not reset the queue. Start and system
frames are never removed by the normal-lane interruption filter.

| Op | Action | Additional request fields |
| --- | --- | --- |
| 1 | Send | All Send fields above |
| 2 | Public TryRecv | None; deliberately ignores pause/busy flags, as Rust `try_recv` does |
| 3 | ReceiveStart attempt | None; marks system work in progress on success |
| 4 | ReceiveSystem attempt | None; Start precedes System; marks system work in progress |
| 5 | ReceiveNormal attempt | None; blocked by pause, system work, Start or System backlog |
| 6 | FinishSystem | None |
| 7 | FinishNormal | None |
| 8 | SetNormalPaused | Word 1: 0 or 1 |
| 9 | Close | None; queued frames remain available to drain |
| 10 | ResetBeforeGeneration | Word 1: cutoff; does not change queue generation |
| 11 | InterruptNow | Word 11: identity present; word 2: identity; word 8: retained epoch |
| 12 | DiscardNormal | None |
| 13 | Snapshot | None |

Operations 3–5 are nonblocking attempts at the corresponding asynchronous
Rust receive behavior. The caller owns retry/wake coordination. Only the
queue lane and state transition execute here; no async runtime is implied.

### Core result and response (128 bytes)

| Result | Meaning |
| --- | --- |
| 0 | Success, including a deduplicated interruption |
| 1 | Full; no admission/epoch side effect committed |
| 2 | Closed; a closed queue can still return queued items before this result |
| 3 | Empty or currently blocked |
| 4 | Invalid input or insufficient initialization/request/response extent |
| 5 | Invalid queue/registry/epoch state |
| 6 | Epoch source exhausted; no new interruption committed |

Results 4 and 5 leave all mutable ranges unchanged. Other results provide a
snapshot in the response. Full/Closed/Empty do not mutate queue state.

| Response word | Meaning |
| --- | --- |
| 0 | Returned item present (0 or 1) |
| 1–5 | Returned handle, frame ID, kind, direction, interruptible flag |
| 6 | Returned item's epoch, or newly admitted/reserved epoch on Send/InterruptNow |
| 7 | Number of normal frames removed by this operation |
| 8 | Total queued length |
| 9 | Queue interruption generation |
| 10 | Dropped count for interruption admission |
| 11 | Idle: all lanes empty and neither worker in progress |
| 12 | At least one uninterruptible normal frame remains |
| 13–15 | System in progress, normal in progress, closed |

Public interruption-reset operations return removed counts without updating
the admission drop counter, matching the separation in `queue.rs`. Normal
frames accepted at or after a cutoff, and every uninterruptible normal frame,
survive that cutoff. Queued older normal frames remain stable relative to
each other when filtering compacts a wrapped ring.

The HIA port adds an explicit exhaustion result before the unsigned epoch
allocator could wrap to zero. This is a deliberate fail-closed boundary at
`u64::MAX`, not an assertion that the existing Rust atomic counter has the
same overflow behavior. Integer transition revisions elsewhere should be
similarly explicit about saturation or wrapping.

## Validation

`test_core_native.py` checks all 179 classifications against the Rust source
contracts, then executes queue semantics against an independent deque/set
model: stable priorities, reserved capacity, instance interruptibility,
shared registry and epoch propagation, duplicate admission, 512-entry cache
eviction, paused/in-progress workers, closed drain, invalid state, output
canaries, and 6,000 deterministic transitions across paired queues.

The test helper verifies source/ABI/compiler/artifact hashes and rejects a
build receipt reporting an interpreter, Rust, C, LLVM, or assembler fallback.
Tests do not claim complete pipeline, provider, transport, or production parity.

## Processor health ABI

`health.hia` ports the serialized transition/verdict rules from
`pipecat-core/src/health.rs`. `health_init(request, state)` takes a 16-byte
request containing `is_usable` and `read_only` (both 0 or 1), and a mutable
state of at least 48 bytes. It initializes transition revision and explicit
restoration generation to zero.

`health_step(request, state, response)` uses a 40-byte request of five words:
operation, value, expected usability, expected revision, expected restoration.
The response has six words: accepted, changed, current usability, revision,
restoration, read-only flag. Results 0, 4 and 5 mean success, invalid input and
invalid state respectively. Results 4/5 preserve all mutable bytes.

| Op | Behavior |
| --- | --- |
| 1 | External setter; ignored with accepted=0 on a read-only view |
| 2 | Owner/controller setter; bypasses the read-only view restriction |
| 3 | Generation-checked outcome; value is permanent-error boolean |
| 4 | Snapshot; does not mutate state |

A true accepted setter increments restoration even when usability and revision
do not change. Revision increments only on usability transitions and saturates
at `u64::MAX`. Restoration wraps like the existing atomic `fetch_add`. An
outcome must match all three expected generation fields; a late outcome cannot
disable a view explicitly restored after admission. Permanent errors cannot
disable a read-only view. Nonpermanent errors preserve health.

Calls sharing health state must be serialized. The caller owns controller
capability privacy and chooses which entry operations an external view can
invoke; a numeric operation code is not itself an unforgeable capability.
Observer registration, weak runtime ownership, notification delivery and
watch-channel integration remain outside this state kernel. The tests cover
5,000 randomized operations plus stale recovery, read-only, saturation,
wrapping, invalid-input and output-canary regressions.
