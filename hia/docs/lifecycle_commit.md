# Composition lifecycle: staged graceful commit owner

`core/lifecycle_commit.hia` extends the frozen
[`core/pipeline_lifecycle.hia`](../core/pipeline_lifecycle.hia) membership slice.
Its HIA code owns the synchronous lifecycle transitions: staging, the shared
seal, ordered descendant publication, cleanup barriers, first-error retention,
shutdown deadlines and publication acknowledgement. It composes the membership
module through the source-bound ABI dependency mechanism.

The source behavior comes from
`rust/crates/pipecat-core/src/pipeline_lifecycle.rs`
(`finish_if_drained`, `publish_graceful_terminal`,
`enforce_shutdown_deadline`, `locally_drained`) and
`rust/crates/pipecat-core/src/pipeline.rs`
(`close_input`, `finish`, `fail`, `wait_terminal_staged`,
the output-boundary stage and output-close guard).

## Publication is a private request/ack transaction

A publication effect is five u64 words:

```text
[8, runtime_identity, publication_token, frame_handle, target_worker_state]
```

This effect requests the original nonblocking output `try_send`. It does not
assert that any output queue has accepted the frame. The native record remains
unfinished and its actual-published bit remains zero. The caller performs one
real `try_send`, then supplies a matching private acknowledgement with its
actual admitted/full/closed result. The native owner consumes the staged
terminal before issuing the request and never issues it a second time.

The caller must hold the composition's admission lock from the call that
requests publication through all chained publication requests and their ACKs.
While a request is pending, the native ABI rejects every other event except a
snapshot. The caller must process the ordered effects before acknowledging the
publication. A successful descendant ACK may request the next descendant;
after the last descendant, the transaction ends unless the root can already
publish. This models the original lock around the synchronous reverse
publication loop. It does not implement a lock or an asynchronous scheduler.

If actual publication succeeded but the ACK's output extent is too small, the
owner rejects that ACK without changing state. The caller must retry the ACK
with a sufficient output allocation, **never repeat the successful try_send**.
The required output extent can be reserved before beginning the transaction.

Only actual publication success sets the published bit. Queue capacity, output
buffer size, an actor wakeup, a requested write, and a completed OS write are
not substitutes for an output-queue publication acknowledgement.

## Preserved lifecycle rules

The first downstream End, EndDetailed or Stop arriving at a runtime boundary
is retained. Later graceful terminals do not replace it. Closing input records
the first close time once; another close or stage does not extend the deadline.

Before sealing, every live unfinished member must have staged its terminal and
must have no pending policy, all queues idle, and all control registrations
empty. A completed background result still holds its control registration
until result/error publication or task disposal completes. Queue emptiness
alone therefore cannot admit graceful commit.

The root closes member nodes under the shared seal and retains live
descendants in registration order. Unfinished descendants publish in reverse
registration order. A publication failure records a group error but does not
stop the remaining reverse publication loop. Already finished descendants do
not publish again; they still participate in the cleanup barrier.

After descendant publication, the root waits for all retained descendants'
actual cleanup-complete observations and rechecks its own drain facts. Only
then may its staged terminal publish. Successful root publication releases the
retained child references while the root object may remain alive.

The first group failure and each runtime's first local failure are retained
independently. Failure forces worker state Failed even after a previous
Ended/Stopped/Cancelled state, preserving cleanup-failure behavior. At a root
advance, an existing group failure takes precedence over graceful progress.
A deadline event independently fails a still unfinished runtime whose elapsed
time reached its timeout. A completed state wins a late deadline tick.

Event order matters. If a child has recorded a group error and the root's
deadline event runs before the root's advance, the root's local cause can be
timeout while the group's first cause remains the child's error. The port
does not replace these two distinct first-error records with one global cause.

A sealed root waiting for cleanup still has a live shutdown deadline. If it
fails or times out while waiting, the original retained descendant list stays
owned until root retirement; failure is not reported as successful reference
release. The native owner follows that behavior.

A child advance cancels the child if its direct owner has disappeared or
finished. This check is against the owner's worker state; the group seal is
not itself evidence that the owner has finished. As in the original method,
repeating this check may emit finish notifications even for an already
finished child without changing that finished state.

## ABI

Initialize this profile with:

```text
lifecycle_commit_init(state, child_capacity, root_identity,
                      processor_count, shutdown_timeout_ns, initial_now_ns)
```

Allocate state using the dependency's `lifecycle_state_bytes(capacity)`.
Capacity is 0 through 4096. The underlying group still enforces the original
4096-member limit. Private identities and member pruning follow
[`pipeline_lifecycle.md`](pipeline_lifecycle.md).

Allocate output using `lifecycle_commit_output_bytes(capacity)`:
`320 + (2 * capacity + 12) * 40` bytes. The maximum is 328480 bytes.
Every step requires this complete extent, making a seal, all reference effects,
and the next publication request representable without partial output.

```text
lifecycle_commit_step(state: mutbuf, event: readbuf, output: mutbuf) -> u32
```

The event is at least 128 bytes: 16 little-endian u64 words. Words 0, 1 and 2
are opcode, target runtime identity and caller-observed monotonic time in
nanoseconds. Arguments start at word 3. Unused event words are ignored.
Caller timestamps must never decrease. Snapshot does not advance the stored
clock. The finite u64 timestamp/identity/token profile has no wraparound.

| Op | Event | Arguments from word 3 |
|---|---|---|
| 1 | Register child | new identity, owner processor index, processor count, timeout ns; target is direct owner |
| 2 | Start boundary observed | none |
| 3 | Close input | none |
| 4 | Stage graceful terminal | FrameData kind 8 End, 9 Stop or 120 EndDetailed; nonzero frame handle |
| 5 | Observe local drain facts | pending policy 0/1, all queues idle 0/1, all controls empty 0/1 |
| 6 | Output-close guard/cleanup completed | none; unfinished runtime fails with error 4 |
| 7 | Runtime's weak identity disappeared | none; retained descendants reject this until released |
| 8 | Finish Cancelled | none; actual worker-drop/cancellation fact |
| 9 | Fail runtime | nonzero private error code/handle |
| 10 | Advance lifecycle | none; root commits/waits, child checks direct owner |
| 11 | Enforce shutdown deadline | none |
| 12 | Acknowledge actual terminal publication | token, outcome: 0 admitted, 1 full, 2 closed/missing output |
| 13 | Query direct-owner admission | source runtime identity, source processor index |
| 14 | Query terminal-staged wait condition | none |
| 15 | Snapshot | none |

Op 8 does not publish a Cancel frame. When it represents a Cancel output
boundary, the caller has already performed the separate actual Cancel output
operation. Worker-drop cancellation needs no output publication. End and Stop
completion in this profile comes through graceful publication ACK, not a
caller-supplied terminal-state boolean.

Builtin failure codes are 1 shutdown timeout, 2 output backpressure, 3 closed
or missing output, and 4 unexpected unfinished supervisor/output-close
completion. Other nonzero codes are private caller-owned errors; their full
error objects and messages remain with the caller.

The low 32-bit native statuses inside the direct borrowed ABI are:

| Status | Meaning |
|---|---|
| 0 | Event/query processed |
| 1 | Registration capacity reached; prior membership pruning may have occurred |
| 2 | Runtime/owner closed, absent or disappeared |
| 3 | Pending publication transaction, or attempted disappearance of a retained child |
| 4 | Invalid argument, decreasing clock, or insufficient event/output extent |
| 5 | Invalid private state or wrong owner profile |
| 7 | Missing, duplicate or mismatched publication ACK |
| 8 | Insufficient publication-token budget; composition remains unsealed |

Statuses 3, 4, 5 and 7 leave state and output unchanged. Other processed events,
including a registration rejection or token-budget refusal, may advance the
observed clock. Token budget is checked before sealing for all possible child
publications plus the root. Tokens never wrap or reuse.

### Output

The first 40 u64 words are a snapshot; effects follow as five-word records.

| Words | Content |
|---|---|
| 0 | Effect count |
| 1 | Selected runtime present |
| 2–25 | Its 24-word runtime record, as documented by the membership module |
| 26 | Group sealed |
| 27–28 | Group error present, first group error |
| 29 | Phase: 0 open, 1 descending publication, 2 waiting/root publication, 3 root publication complete |
| 30 | Last accepted monotonic timestamp |
| 31 | Retained membership count |
| 32–34 | Pending publication kind 0 none/1 child/2 root, runtime identity, token |
| 35 | Number of child references retained by root |
| 36 | Next publication token |
| 37–38 | Child slot capacity, membership child count |
| 39 | Query result |

Op 13's query result is 1 when direct-owner identity admission is true, otherwise
0. Op 14 returns 0 pending, 1 staged or Ended/Stopped, 2 finished closed, or
3 local failure. The local failure check precedes the ready check, which
precedes the closed check.

Each effect is `[kind, identity, argument0, argument1, argument2]`:

| Kind | Required caller action or ownership change |
|---|---|
| 1 | Wake the runtime's input senders after input closure |
| 2 | Notify terminal waiters |
| 3 | Close runtime queues |
| 4 | Publish worker-state watch value in argument0 |
| 5 | Close the runtime's nodes to new registrations |
| 6 | Retain the live descendant runtime |
| 7 | Release a retained descendant reference |
| 8 | Attempt terminal publication using token, handle and target state |
| 9 | Dispose the duplicate newly offered terminal handle in argument0 |

The finish effect order is worker-state watch, terminal notification, queue
closure. Consuming an effect does not manufacture a cleanup completion.
Unused output tail bytes are not records.

## Integration boundary

This is a private synchronous owner ABI. Callers must serialize events with
the composition admission lock and maintain valid strong references while
supplying liveness facts and applying retention effects. Frame handles,
runtime references, errors and processor identities are private capabilities,
not public integers accepted from remote peers. The state allocation is
owner-private and must not be edited by a caller. Header/extent checks are
not a general parser for hostile serialized state.

The caller still owns actual queues, locks, task handles, actor shutdown,
background-result publication, frame payload storage, output consumers,
watchers, timers, and cleanup execution. A cleanup event must follow actual
completed cleanup and output-close work. Unpublished staged handles remain
owned until publication or actual runtime retirement; retirement must dispose
them. The membership-only observation/seal API must not be mixed into an active
commit owner to bypass its event protocol.

There is no claim here of an integrated native async pipeline, native task
scheduler, service transport or whole-project rewrite. The syscall carrier
and this owner have separate acknowledgements: successful OS write completion
cannot acknowledge a lifecycle output-queue publication.

## Qualification

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/hia-toolchain \
PYTHONPATH=hia/tests python3 -m unittest \
  test_pipeline_lifecycle_native test_lifecycle_commit_native -v
```

The tests compile and execute HIA through the pinned direct native backend.
Targeted cases use separate bounded Python output queues to generate actual
test publication outcomes. The independent object model uses an ordered
member graph and reverse publication worklist, comparing 6144 event
transitions, every member's complete metadata record, group state and each
publication request. These are explicit test oracles and effect carriers;
the production transition code executes in HIA machine code.
