# Native lifecycle publication into native output queues

`core/composition_queue.hia` composes the unchanged
[`lifecycle_commit.hia`](../core/lifecycle_commit.hia) and
[`queue.hia`](../core/queue.hia) modules. Terminal publication decisions and
acknowledgements execute entirely in HIA machine code.

For a lifecycle publication request, the composition loads the destination's
native queue state, invokes the existing `queue_step` Send operation, stores
the updated queue, and passes that operation's actual result to
`lifecycle_commit_step` as the matching publication ACK. Queue result 0 maps
to admitted, 1 to full, and 2 to closed. A subsequent descendant publication
is processed in the same call. The host does not select publication outcomes.

The returned report contains publication **receipts**, never pending
publication requests for a host to execute. A successful call is quiescent:
there is no outstanding lifecycle publication token. External opcode 12 ACKs,
including duplicates of previously successful tokens, are rejected.

## Explicit bounded output profile

One composition admits at most 32 runtime/output-queue bindings over its entire
lifetime: the root plus a configurable 0–31 children. Each native output queue
has 1–64 normal slots. The underlying native queue still has its reserved Start
lane and a one-slot System lane, but this profile does not admit records into
those lanes.

Output records are normal-priority and explicitly uninterruptible. This gives
the admitted profile FIFO output behavior and prevents interruption filtering
from discarding handles without an ownership notification. Ordinary output
Send rejects system/start priorities and pipeline terminal kinds. End,
EndDetailed and Stop enter through lifecycle staging and publish through the
native transaction. Reset, interruption, DiscardNormal and lane-worker
operations are not exposed.

This restriction matters because the original pipeline output uses FIFO
`mpsc`, whereas the reusable native `FrameQueue` supports priority lanes
and interruption. The profile does not claim arbitrary-frame output parity.

Runtime identities are private and nonreused, as in the membership owner ABI.
Output bindings are never recycled during the composition's lifetime.
Completed lifecycle members can be pruned while their output queues still
contain frames. Their old output queues remain accessible by the original
runtime identity and can be drained after membership pruning. A later runtime
cannot acquire their queued handles or storage. The lifetime binding limit
can therefore report full even when the lifecycle membership list has room.

The caller supplies the original frame handle, frame ID and kind. These are
distinct values: the handle is a private payload ownership capability; the
frame ID is copied verbatim and does not authenticate ownership. The native
queue preserves all three, including End versus EndDetailed. Direction is
downstream and interruptibility is false in this profile.

## Admission lock and effect boundary

The caller must hold one composition admission lock for the whole call,
including all output queue access, and process its returned ordered effects
before releasing that lock. Concurrent output consumers use the same lock.
All external runtime objects and staged payload references must stay live
through the call.

Within that serialized boundary, the composition performs the complete
publication transaction. It does not release the lock between a descendant's
actual queue operation and its matching lifecycle ACK. All chained descendant
publications retain reverse registration order. No asynchronous wait or host
callback can intervene between them.

Other lifecycle effects—watch updates, sender wakes, terminal notifications,
processor-queue closure and external runtime-reference bookkeeping—are
returned in order for the caller to apply while still holding the lock.
Publication receipts occupy the position at which the corresponding native
queue operation completed. This is a bounded serialized profile; it does not
claim the full set of asynchronous observer interleavings of Tokio.

The native queues here are **output queues**. Lifecycle effect 3 still refers
to processor queue closure and is forwarded to the caller; it must not be
mistaken for output closure. When the caller supplies actual completed
cleanup/output-close fact 6, the composition closes that runtime's native
output queue using the actual `queue_step` Close operation. Runtime
disappearance, event 7, also closes its output queue. Closing a queue preserves
its buffered records for subsequent native dequeue.

Root completion waits for descendant cleanup facts, not for consumption of
all buffered child output. An already cleaned-up child's output may remain
buffered and drain after the root terminal is published, matching the
distinction in the original lifecycle.

## Buffer interface

All values and records are little-endian u64 words. All buffers are caller
allocated, initialized, nonoverlapping and live for the call. Each borrowed
range is bounded by the direct ABI to 1 MiB. The implementation creates no
new payload allocation.

The scalar size queries are:

| Query | Meaning |
|---|---|
| `lifecycle_state_bytes(child_capacity)` | Lifecycle metadata size, from the dependency |
| `composition_queue_bytes(normal_capacity)` | One reusable queue workspace |
| `composition_arena_bytes(child_capacity, normal_capacity)` | Binding metadata, persistent packed queue states and report workspace |
| `composition_output_bytes(child_capacity)` | Final report extent |

The composition size queries return zero outside the profile bounds. A shared
interruption registry requires 8224 bytes, its epoch source 16 bytes, and the
mutable request workspace 128 bytes. Registry and epoch source are private
to this profile and initialized once with the composition. The profile
exposes no interruption operation.

Initialize with seven borrowed buffers:

```text
composition_init(config: readbuf, lifecycle: mutbuf, arena: mutbuf,
                 registry: mutbuf, epochs: mutbuf,
                 queue_workspace: mutbuf, request_workspace: mutbuf)
```

The config is six u64 words: child capacity, normal capacity, root identity,
root processor count, root shutdown timeout ns and initial monotonic time ns.
Root identity and processor count must be nonzero. Initialization is for a
fresh owner: it is not a disposal operation for previously owned payloads.

Call with eight borrowed buffers:

```text
composition_step(lifecycle: mutbuf, arena: mutbuf, registry: mutbuf,
                 epochs: mutbuf, queue_workspace: mutbuf,
                 request_workspace: mutbuf, event: readbuf, output: mutbuf)
```

The queue workspace is a temporary native copy of one selected packed queue.
The HIA implementation copies a queue in, calls the original queue operation,
and copies it back. A temporary read reborrow of the mutable request workspace
allows direct calls to the unchanged read-request APIs; the loan ends before
the next request is written. These are verified HIA operations, not a host
parser or host queue implementation.

### Events

The event is at least 128 bytes. Its first three words are operation, target
runtime identity, and nondecreasing monotonic time ns. Arguments begin at word
3. All lifecycle events are those documented in
[`lifecycle_commit.md`](lifecycle_commit.md), with these differences:

| Event | Composition behavior |
|---|---|
| 1 Register | Also binds and initializes a fresh native output queue |
| 4 Stage | Arguments: graceful kind, nonzero payload handle, **original frame ID** |
| 6 Cleanup completed | Records the actual cleanup fact, then closes the native output queue |
| 7 Runtime disappeared | Records disappearance and closes the output queue; retained children still reject premature disappearance |
| 10 Advance | Runs all immediate native publication/ACK operations before returning |
| 12 Publication ACK | Always rejected; only the native composition generates ACKs |

Additional output operations are:

| Op | Operation | Arguments from word 3 |
|---|---|---|
| 21 | Send an ordinary output record | nonzero handle, frame ID, normal nonterminal kind |
| 22 | Public output TryRecv | none |
| 23 | Close output queue | none |
| 24 | Snapshot output queue | none |

Op 21 requires a live unfinished runtime and an unsealed composition, and
then uses the actual queue result for capacity/closed decisions. Staged input
closure alone does not prohibit the output produced by draining work.
After graceful completion, ordinary output Send rejects new records.

Operations 22–24 address the stable queue binding even if the lifecycle record
has already been pruned. Public receive retains the queue's original rule:
buffered items can drain after Close. Snapshot operations 15 and 24 do not
advance the stored clock.

The low 32-bit native status inside the borrowed ABI result is:

| Status | Meaning |
|---|---|
| 0 | Event processed, or actual output operation succeeded |
| 1 | Registration/binding capacity or ordinary output queue full |
| 2 | Runtime/owner missing or closed, or actual output queue closed |
| 3 | Actual output receive empty, or a retained runtime cannot disappear |
| 4 | Invalid event/config or insufficient event/output extent |
| 5 | Invalid private composition, queue, registry or epoch state/workspace |
| 7 | External publication ACK refused |
| 8 | Lifecycle publication-token budget exhausted before sealing |
| 9 | Internal composition invariant failed; owner is faulted and cannot resume |

A graceful publication Full/Closed is reported by receipt and lifecycle
failure state; the enclosing Advance event itself normally returns 0 because
its transition was processed. Ordinary output Send reports Full/Closed
directly. Unexpected native queue results are never treated as successful
publication or forged into a Full/Closed ACK.

Invalid event and extent rejection preserves persistent owner state. Queue
validation may overwrite only the queue workspace before reporting invalid
private queue state. Output is untouched for validation failures. Status 9
is a fail-closed invariant fault, not permission to retry a possibly completed
publication. Subsequent calls reject the faulted owner.


## Report and ownership

Output begins with 64 u64 words. Words 0–39 are the lifecycle snapshot layout
from the commit owner, with word 0 replaced by the composition's complete
ordered effect count. Additional words are:

| Words | Content |
|---|---|
| 40 | Runtime/output bindings used |
| 41 | Lifetime binding capacity |
| 42 | Normal capacity of each queue |
| 43–44 | Total terminal publication attempts and successful admissions |
| 45 | Terminal publications processed during this call |
| 46 | Last actual native queue status in this call |
| 47 | Native queue result present |
| 48–63 | The native queue's unchanged 16-word response |

When no queue operation ran, words 46–63 are zero. The original queue response
includes a returned-item presence bit, handle, frame ID, kind, direction,
interruptibility, generation, queue length and closed state. See
[`core/README.md`](../core/README.md) for its complete field mapping.

Five-word effects follow at word 64. Lifecycle effects other than publication
request 8 retain their original encodings. Request 8 is consumed internally
and replaced by:

| Kind | Five-word record |
|---|---|
| 10 | `[10, runtime_id, token, handle, actual_queue_result]` |
| 11 | `[11, runtime_id, handle, token_or_zero, disposal_reason]` |

Effect 10 is a completed publication receipt. The actual queue result is
0 admitted, 1 full or 2 closed. Do not execute or acknowledge it again.

Effect 11 requires releasing one owned payload reference. Its reason is
1 publication full, 2 publication closed, or 3 runtime retirement with an
unpublished staged terminal. Retirement has no publication token and uses
zero. Retirement clears that unconsumed staged handle from the lifecycle
record and emits its disposal once. A repeated disappearance event cannot
dispose it again.

The reference-transfer contract is:

1. A caller presenting a new ordinary output record owns one payload
   reference. Successful native admission transfers that reference to the
   queue. An ordinary Full/Closed result leaves the caller's reference
   unchanged and emits no disposal.
2. A caller staging a graceful terminal transfers one reference into the
   staged-terminal owner. A duplicate stage preserves the first terminal and
   returns existing lifecycle effect 9 for disposal of the newly offered
   reference.
3. Successful terminal publication transfers the staged reference to the
   native output queue without incrementing or decrementing its reference
   count.
4. Failed terminal publication consumes the stage and emits effect 11 for its
   exact handle. Native queue failure alone leaves ownership unchanged; this
   explicit disposal accounts for the lifecycle's consumption of the failed
   terminal.
5. Native dequeue transfers the queue's reference to its consumer. The
   consumer releases it after use.
6. A staged terminal that never reached publication remains owned until
   runtime retirement. Event 7 emits its disposal. Retirement never disposes
   a terminal already admitted to a queue: the queue still owns that reference
   and permits it to drain after closure.

A handle shared by several frames needs a separate retained reference for
each owner. Equal numeric handles do not manufacture those references.
Frame IDs remain a separate metadata field and may be zero or contain any
u64 value.

This composition transports opaque handles and ownership events. It does
not yet invoke the separate native payload arena's retain/release operations
or own byte-payload storage. An integrating caller must apply these transfers
and disposal effects to its actual private payload owner while preserving
I/O leases. A completed OS write is not a queue publication result.

The profile deliberately exposes no count-only reset/discard operation that
could lose victim handles. Before freeing or reinitializing the composition,
the caller must drain and release all queued references, retire remaining
staged references, and settle external payload leases. Closing a queue does
not itself discard buffered ownership.

## Storage and remaining integration

The private arena contains a 32-word header, eight metadata words for each
lifetime binding, each complete native queue allocation, and a bounded report
area. Runtime-to-output bindings use identities, not mutable indices into the
pruned lifecycle member vector. The report reserves
`8 * (child_capacity + 1) + 16` effect records.

All persistent buffers are owner-private. The entry checks bounds and native
queue/registry/epoch invariants; it is not an untrusted serialized-state
parser. No caller may separately mutate these queues or use the dependency's
standalone lifecycle ACK API on an active composition.

This batch closes the gap between lifecycle publication requests and actual
native queue admission. Processor execution, asynchronous scheduling,
transport I/O, watcher delivery, real task cancellation, cleanup execution,
byte-payload reference counting and service integration remain outside this
profile. Drain and cleanup events still require real facts from those owners.

## Qualification

Run:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/hia-toolchain \
PYTHONPATH=hia/tests python3 -m unittest test_composition_queue_native -v
```

Tests invoke the compiled composition directly. No Python callback performs
publication, supplies a terminal ACK or chooses its outcome.

Qualification covers admitted/full/closed native results, exact handles and
frame metadata, reverse order within one native call, cleanup before root
completion, buffered output after cleanup/pruning, external ACK rejection,
first-error precedence, ordinary output ownership on backpressure,
unpublished-terminal disposal, the complete 32-runtime profile and its
218-effect all-descendants-full case.

An independent FIFO model compares 1200 output operations across packed
queues. A separate 96-composition matrix derives expected publication outcomes
from independently maintained queue contents and closure states, then checks
native publication order, group/local failure results, retention, and every
dequeued frame. These models are test oracles; all production decisions stay
inside the native composition.
