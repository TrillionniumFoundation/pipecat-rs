# Native owned payload/queue composition

`core/owned_composition.hia` connects the frozen
[`composition_queue`](composition_queue.md) and
[`payload_arena`](payload_arena.md) modules. All admission, reference
retention/release, queue publication ACKs, dequeue ownership transfer and
disposal decisions execute in HIA. Python is used for compilation and tests,
not as a production ownership or publication callback.

The composition calls the real native payload arena and stores real immutable
bytes. It calls the real native output queues. A failed terminal publication,
duplicate stage or runtime retirement invokes the arena's actual Release
operation, including its zero-reference, lease-pinning and byte-scrubbing
rules.

## Ownership accounts

For each live payload, the owner tracks three ordinary-reference accounts:

- **Caller**: available to the owner API's external caller.
- **Staged**: held by one or more runtime terminal stages.
- **Queued**: held by actual native output queue entries.

Their sum must equal the payload arena's actual ordinary reference count.
The wrapper validates this invariant against native arena state. A private
per-runtime table also records which staged handle belongs to each stable
runtime/output binding.

The caller cannot send, stage, retain, release, start a new lease or perform an
ordinary byte copy using only a queue's or terminal stage's reference. Such an
operation returns NoRef even if another account still keeps the payload alive.
Native dequeue returns one queued reference to the caller account.

Admission creates one caller reference. Explicit Retain creates another caller
reference using the real arena operation. A successful ordinary Send moves
one caller reference to Queued without changing the arena count. Full/Closed
ordinary Send leaves the caller reference unchanged. First terminal staging
moves one caller reference to Staged.

Successful terminal publication moves one Staged reference to Queued. Failed
publication releases exactly the consumed staged reference through the arena.
A duplicate stage releases the newly offered caller reference and keeps the
first stage. Sharing an immutable handle across stages or queues therefore
requires actual retained references; an equal integer handle does not create
an ownership interest.

The admitted kind and public frame ID are immutable arena metadata. Stage and
ordinary Send must match both before reaching the queue composition. A frame
ID is not a payload handle, and cannot be used to retag or recover ownership.

### Pruned runtime stages

Lifecycle membership can prune a completed, cleaned-up runtime before its
last external runtime reference disappears. Its unpublished staged payload
must remain owned until actual retirement.

The owned composition's stage table follows stable runtime/output bindings,
not indices in the pruned membership list. It retains that staged reference
through pruning and releases it on explicit runtime disappearance, even when
the inner membership record no longer exists. This retirement succeeds once;
a repeated event cannot release it again. Queued payloads remain owned by
their queues and drain independently.

## Bounded profile

| Resource | Supported bound |
|---|---:|
| Lifetime runtime/output bindings | Root plus 0–7 children |
| Normal output slots per runtime | 1–8 |
| Payload slots | 1–32 |
| Bytes per payload slot | 1–4096 |
| Payload lease slots | 1–32 |
| Maximum payload storage | 131072 bytes |
| Maximum packed owner state | 93488 bytes |
| Step output | 8192 bytes |

The output profile remains normal-priority, downstream and uninterruptible.
No count-only interruption/reset/discard operation is exposed. Other
priorities and arbitrary 179-variant typed-frame ownership remain outside
this profile.

The native payload arena's six body profiles remain available: opaque bytes,
selected UTF-8 text, PCM16, selected unit bodies, optional string reasons and
optional JSON Value reasons. Their exact kinds, arguments and validation
rules are documented in [payload_arena.md](payload_arena.md). Opaque profile 1
records a kind association; it does not attest to the complete typed payload
of that kind.

This is immutable body ownership, not a replacement for complete Frame clone,
full headers, PTS, arbitrary metadata, provenance, tool continuations,
callbacks, images or processor references.

## Lifetime and I/O leases

A lease is a separate byte-storage pin. A caller-owned reference is required
to begin a new lease. An existing lease can remain active after a reference
moves to a queue or after the last ordinary reference is released.

Automatic disposal of a failed terminal therefore cannot scrub bytes still
pinned by pending I/O. At zero ordinary references, Retain, ordinary Copy and
new lease creation are refused. Existing leases can still issue, copy and
settle their admitted attempts through the real arena.

Cancellation while an attempt is pending records cancellation intent; it does
not retire bytes or forget the attempt. Only a matching actual result settles
that attempt. Positive counts, EAGAIN/EINTR, incomplete progress, cancellation,
stale attempt rejection and retirement use the unchanged arena implementation.

Queue-publication ACKs are generated entirely inside HIA from actual queue
results. An I/O ACK is a separate private carrier fact containing the actual
syscall result. The wrapper runs all validation and state transitions in HIA;
it does not infer a completed write from queue admission or available capacity.

Tests include physical Linux pipe writes and a full nonblocking pipe producing
real EAGAIN. The test adapter supplies the returned syscall count/errno. There
is no production Python retain/release or ACK-decision implementation.

## Native ABI

All packed records contain little-endian u64 words. Borrowed exports return
the direct ABI status in high32 and the native result in low32.

```text
owned_state_bytes(children, normal_slots, payload_slots, lease_slots) -> u64
owned_storage_bytes(payload_slots, slot_capacity) -> u64
owned_output_bytes(children) -> u64

owned_ids_init(ids: mutbuf) -> u32

owned_init(config: readbuf, ids: mutbuf, state: mutbuf,
           storage: mutbuf) -> u32

owned_step(ids: mutbuf, state: mutbuf, storage: mutbuf,
           event: readbuf, source: readbuf, output: mutbuf) -> u32
```

The size queries return zero for invalid bounds. `owned_output_bytes`
returns 8192 for every admitted child capacity.

The ID source is 16 bytes and must be initialized exactly once. All owner
instances exchanging handles share that same never-reset source and its
serialization boundary. It allocates distinct arena, body, lease and attempt
IDs. Reinitializing either a live ID source or an owned state is refused.
Separate ID domains must not exchange bare handles.

The initialization config has nine words:

1. Child binding capacity.
2. Normal output capacity.
3. Payload slot count.
4. Bytes per payload slot.
5. Lease slot count.
6. Nonzero root runtime identity.
7. Nonzero root processor count.
8. Root shutdown timeout ns.
9. Initial monotonic time ns.

Runtime IDs and payload/lease IDs are separate private identity types. The
state and storage allocations remain caller-owned live memory; HIA owns their
logical contents and reuse.

### Native scratch ownership

The packed state includes the lifecycle metadata, output queue banks, registry,
epoch source, arena metadata and ownership accounts. The implementation
allocates bounded native scratch owners with `buffer.try_new`, copies the
relevant private states, calls the unchanged component APIs, and commits the
result.

The maximum scratch payload allocation is 105616 bytes per call. Every
successful or failed allocation path drops all acquired scratch owners;
every borrowed loan ends before its owner is dropped. Allocation failure
returns a native error before mutating persistent owner data. Memory
allocation/free and memory-copy imports are the direct backend's normal
runtime operations, not C/Rust transition fallbacks.

## Event grammars

Events are at least 128 bytes. Their operation selects one of two existing
grammars.

### Lifecycle and output events

Operations 1–24 use [composition_queue.md](composition_queue.md): operation,
runtime identity, monotonic timestamp, then arguments. Operations not exposed
by that profile remain invalid. Public ACK operation 12 is still refused.

Stage (4) supplies kind, handle and original frame ID. Ordinary output Send
(21) supplies handle, original frame ID and kind. Both require one available
caller reference and matching native payload metadata.

Public TryRecv (22) moves the returned queue reference into the caller
account. Cleanup (6) remains a real completed-cleanup fact. Runtime
disappearance (7) also disposes any unpublished stage retained after membership
pruning.

### Payload events

Operations 101–111 are the arena's operations 1–11 plus 100. All remaining
words use the arena's exact request layout:

| Word | Meaning |
|---:|---|
| 0 | Owned operation 101–111 |
| 1–3 | Handle, lease ID, attempt ID |
| 4–6 | Body profile, kind, public frame ID |
| 7–8 | Source/payload offset, length or maximum attempt length |
| 9–11 | Profile arguments |
| 12 | Actual signed syscall result encoded as u64 bits |
| 13–15 | Reserved zero |

`source` contains admission bytes for op101 and is ignored by other events.

| Owned op | Native operation |
|---|---|
| 101 | Admit and copy immutable body; create one caller reference |
| 102 | Retain one caller reference |
| 103 | Release one caller reference |
| 104 | Begin a lease using caller ownership |
| 105 | Issue a bounded I/O attempt |
| 106 | Settle the matching actual I/O result |
| 107 | Request lease cancellation |
| 108 | Release a lease with no pending attempt |
| 109 | Observe a payload, including lease-only retention |
| 110 | Observe a lease |
| 111 | Observe arena capacity |

Payload events do not use the lifecycle timestamp field and do not advance
its clock. Lease and attempt IDs in words2–3 must not be confused with a
runtime identity or timestamp.

Two additional read operations return actual native bytes:

- **112 Ordinary Copy:** handle in word1, start in word7, length in word8.
  One caller reference is required.
- **113 I/O Copy:** lease in word2 and matching pending attempt in word3.
  Exactly the admitted pending range is copied, even if ordinary references
  have reached zero.

All other words for these two copy operations must be zero. The body bytes
are returned starting at byte384; the copied byte count is output word6.


## Successful response

The output starts with a 16-word owned-composition header:

| Word | Meaning |
|---:|---|
| 0 | Response kind: 1 composition, 2 payload event, 3 byte copy |
| 1 | Processed native result |
| 2 | Selected payload handle, or zero for a group-only observation |
| 3–5 | Selected handle's caller, staged and queued reference accounts |
| 6 | Copied byte count for response kind3 |
| 7 | Reserved zero |
| 8 | Automatic disposals completed in this call |
| 9 | Cumulative automatic disposals |
| 10 | Payload response present |
| 11 | Composition response present |
| 12–15 | Reserved zero |

Words16–47 contain the arena's unchanged 32-word response. For a composition
call with several automatic disposals, this is the last payload operation's
response. Use payload Observe to inspect any particular surviving handle.

For response kind1, the complete native composition report starts at word48
(byte384). Its effects consequently start at word112. Publication receipt
kind10 retains its encoding and describes an actual native queue result.

Two inner disposal effects are consumed instead of forwarded as obligations:

| Completed receipt | Encoding |
|---|---|
| 109 | Original duplicate-stage effect9 fields, with kind changed to109 |
| 111 | Original failed-terminal/retirement effect11 fields, with kind changed to111 |

These receipts mean that the real arena Release has already succeeded.
**Do not release those references again.** Ordinary dequeue is still a
transfer to the caller, not an automatic final release.

For response kind3, bytes beginning at byte384 are the copy result instead
of a composition report. Other output tail bytes are unspecified. Presence
flags and counts determine which fields are meaningful.

## Results and failure handling

The composition's ordinary statuses 0–8 retain their documented meaning.
In particular, ordinary output Full/Closed leaves caller ownership unchanged;
a processed graceful publication failure reports lifecycle failure and its
completed disposal receipt.

Arena errors retain their values:

| Native result | Meaning |
|---|---|
| 0x80000001 | Invalid request/profile parameters or reinitialization |
| 0x80000002 | Insufficient extent or body/slot capacity |
| 0x80000003 | Payload or lease slots full |
| 0x80000004 | Stale/unknown handle, lease or attempt |
| 0x80000005 | No caller-owned ordinary reference; arena itself also forbids resurrection at refs0 |
| 0x80000006 | Pending attempt prevents the requested lease operation |
| 0x80000007 | Invalid body format or Stage/Send metadata mismatch |
| 0x80000008 | Arena identity/reference exhaustion |
| 0x80000009 | Invalid owner/ID state or ownership-account invariant |
| 0x8000000A | Bounded native scratch allocation failed |
| 0x8000000B | Internal composition invariant fault; owner is faulted |

Validation, format, stale-identity, insufficient-caller-reference and allocation
rejections preserve persistent state and output. A failed ordinary queue
operation is a processed event and can update its report/clock without
consuming a reference.

An internal invariant failure is fail-closed. Already completed native actions
are preserved, the packed owner is marked faulted, and later calls refuse
to resume. It is not safe to retry a possibly completed queue publication or
release based on that result. This path is distinct from normal Full/Closed
and invalid caller inputs.

## Serialization and integration boundary

The caller holds the same owner/admission lock across IDs, state, storage,
queue effects and lease effect facts. All owners sharing the identity source
coordinate access to it. Runtime identities, payload handles, leases and
attempt IDs are private capabilities supplied by their local owner paths,
not remote wire IDs.

The backing memory and packed state are private to this composition. Calling
the standalone arena/queue/lifecycle mutation APIs on the same logical state
would bypass the reference accounts and is outside the contract. State
checks do not make arbitrary serialized bytes trustworthy.

The component owns the lifecycle/queue/body transitions within this serialized
profile. It still requires actual external facts for processor drain,
supervisor cleanup and syscall completion. It does not execute arbitrary
processors, run a native async scheduler, deliver watcher callbacks, establish
network transports or port every typed frame and provider.

The byte-copy interface is qualified for serialized synchronous access.
Pending leases do not authorize concurrent DMA or arbitrary foreign reads
against a simultaneous mutable storage call. A future mechanical I/O carrier
must keep the same immutable lease and acknowledgement boundary.

## Qualification

Run:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/hia-toolchain \
PYTHONPATH=hia/tests python3 -m unittest test_owned_composition_native -v
```

The suite compiles and executes the real native dependency graph. It checks
actual copied bytes, reference transfers, attempts to misuse queued ownership,
ordinary backpressure, exact terminal disposal, shared handles with distinct
references, metadata mismatch, membership pruning before retirement, identity
reuse prevention, empty/full/stale cases, strict payload validation, maximum
bounds and short-output atomicity.

An independent reference-count/FIFO model compares 1200 mixed admission,
retain, release, Send, TryRecv and Copy transitions and checks each live
payload's actual native reference total after every transition.

Physical pipe controls exercise positive writes and real EAGAIN. They verify
that automatic failed-publication disposal can reduce ordinary refs to zero
while a pending lease keeps the exact bytes live, cancellation retains the
attempt, stale tokens are rejected, and only the matching actual completion
permits final scrubbing. They also check that caller-owned references preserve
the body after a cancelled lease finishes.
