# Bounded native payload arena

[runtime/payload_arena.hia](../runtime/payload_arena.hia) owns immutable byte
payloads in bounded caller-supplied storage. HIA decides admission/copy, private
handle allocation, reference retention/release, I/O leases, partial progress,
cancellation, retirement and slot reuse. No Python production transition or
callback supplies those decisions.

The backing allocations remain caller-owned live memory. Arena ownership means
that HIA exclusively controls their logical use and reuse. This kernel is not
yet wired into the standalone effect carrier, lifecycle publication, or a full
Pipecat queue/worker runtime.

## Original ownership and scope

The original [Frame definitions][frames] include public IDs, names, PTS, metadata,
transport identifiers and typed data, plus private observation/provenance,
interruption and continuation/tool capabilities. Text owns String data and flags;
audio owns Vec bytes, rate, channels and optional context ID. Frame cloning
copies ordinary owned strings/vectors while sharing selected Arc capabilities.
[Other payloads][payloads] contain callbacks, processor references and local
objects.

The [Rust queue][queue] moves a DirectedFrame into an admitted entry and returns
the offered frame on Full/Closed. Deduplication and filtering can consume/drop
frames without leaving a queue entry. Arena references support transfer of one
ownership interest, but immutable body retention is not a port of Frame clone,
duplicate identity, private provenance, or all 179 typed payloads.

Kind numbers use the [existing HIA catalog](../core/frame_kinds.json). Private
arena handles are separate from public frame IDs and declared kinds.

## Bounds and private identity domain

| Resource | Bound |
|---|---:|
| Payload slots | 1–256 |
| Bytes per slot | 1–65,536 |
| Total payload storage | At most 1,048,576 bytes |
| Simultaneously retained leases | 1–1,024 |
| Metadata size | 128 + 128 * slots + 96 * lease_slots |
| Shared identity source | 16 bytes |
| Step request / response | 128 / 256 bytes |

Fixed slots keep retained offsets stable. Unused space in another slot does not
increase a payload's capacity; this is not a general compacting heap.

Every arena whose handles share queues uses one private, never-reset identity
source. Arena initialization, body admission, lease creation, and each I/O
attempt consume distinct positive IDs. Slots may be recycled, but IDs do not
repeat. Zero is invalid; allocation stops before u64::MAX wraps. The final
admissible ID is u64::MAX - 1, and cleanup still works after exhaustion.

All calls sharing an arena or ID source must be serialized under the native
owner/admission lock. The source must outlive every live or stale handle in its
domain. Reinitialization is refused. Separate domains must not exchange bare
handles or restart a counter while old handles remain meaningful. Counter
rollback relative to that arena is refused, but owner state is opaque, not a
hostile serialization format.

Handles, lease IDs and attempt IDs must not come from remote JSON or wire frame
IDs. They are private references, not cryptographic authorization. Production
callers must not modify owner metadata or identity counters.

## Admitted immutable body profiles

Admission copies the selected source interval and records its profile, kind,
public frame ID and three arguments.

| Profile | Kinds | Body and arguments |
|---|---|---|
| 1, opaque bytes | 0–179 | Any bytes; arguments zero. Kind 0 is an untyped blob. A nonzero kind records association without attesting to a complete typed payload. |
| 2, text | 13 Text, 14 LlmText, 15 InputText, 16 VisionText, 43 LlmThoughtText | Strict UTF-8. Arg0 skip_tts: 0 None / 1 false / 2 true. Arg1 inter-frame-spaces boolean. Arg2 append-to-context boolean. |
| 3, PCM16 | 25 InputAudio, 26 OutputAudio, 27 TtsAudio | Signed little-endian interleaved bytes. Arg0 nonzero u32 rate; arg1 nonzero u16 channels; arg2 zero. Length is divisible by 2 * channels. Context ID is absent. |
| 4, selected unit bodies | 9 Stop, 11 Interruption, 35 LlmResponseStart, 36 LlmResponseEnd, 38 LlmRun | Empty bytes and zero arguments. |
| 5, optional string reason | 8 End, 10 Cancel | Arg0 presence. Absent requires empty bytes; present accepts strict UTF-8, including empty string. Args1–2 zero. |
| 6, optional JSON Value reason | 120 EndDetailed, 121 CancelDetailed | Arg0 presence. Absent requires empty bytes; present requires default serde_json Value admission, including numeric range/depth. Args1–2 zero. |

Profile 6 preserves JSON source bytes; it does not allocate or normalize a Value
tree. Present JSON null differs from an absent reason. Its parser follows the
[existing Value contract](json_value.md). Full Frame headers, arbitrary metadata,
provenance, audio context IDs, images and callbacks remain separate work.

## Exported ABI

```text
pc_payload_state_bytes(slots: u64, leases: u64) -> u64
pc_payload_storage_bytes(slots: u64, slot_capacity: u64) -> u64
pc_payload_ids_init(ids: mutbuf) -> u32
pc_payload_arena_init(ids: mutbuf, arena: mutbuf, storage: mutbuf,
                      slots: u64, slot_capacity: u64, leases: u64) -> u32
pc_payload_step(request: readbuf, source: readbuf, ids: mutbuf,
                 arena: mutbuf, storage: mutbuf, response: mutbuf) -> u32
pc_payload_copy(arena: readbuf, storage: readbuf, handle: u64,
                 start: u64, length: u64, output: mutbuf) -> u32
pc_payload_io_copy(arena: readbuf, storage: readbuf, lease_id: u64,
                    operation_id: u64, output: mutbuf) -> u32
```

Size queries return zero for invalid configurations. Initialization clears the
required prefixes. Input source and output must not alias mutable owner ranges;
unaligned byte buffers are supported. Each foreign extent remains capped at
1 MiB by the existing borrowed wrapper.

Ordinary copy requires a live ordinary reference. Once references reach zero,
leases can keep the body pinned, but retain, new-lease admission and ordinary
copy are refused. Existing leases can still issue/complete their I/O. I/O copy
requires a matching pending attempt and copies exactly its admitted range. A
future private carrier may use the admitted offset directly while maintaining
the same lease and borrowed-memory invariants.

## Step requests

Requests are 16 little-endian u64 words:

| Word | Meaning |
|---:|---|
| 0 | Operation |
| 1–3 | Payload handle, lease ID, I/O operation ID |
| 4–6 | Body profile, frame kind, public frame ID |
| 7–8 | Source/payload offset, length or maximum attempt length |
| 9–11 | Profile arguments |
| 12 | Actual signed syscall result represented as u64 bits |
| 13–15 | Reserved, zero |

Unused fields must be zero. Only admission examines the source buffer.

| Op | Action | Meaningful additional fields |
|---:|---|---|
| 1 | Admit/copy body, creating one reference | Profile/kind/frame ID, source offset/length, profile arguments |
| 2 | Retain reference | Handle |
| 3 | Release reference | Handle |
| 4 | Begin lease over a nonempty body range | Handle, payload offset/length |
| 5 | Issue attempt | Lease ID, maximum length 1–65,536 |
| 6 | Acknowledge actual completed attempt | Lease ID, matching attempt ID, signed result |
| 7 | Request lease cancellation | Lease ID |
| 8 | Explicitly release a lease without a pending attempt | Lease ID |
| 9 | Observe retained payload, including one pinned only by leases | Handle |
| 10 | Observe live lease | Lease ID |
| 11 | Observe arena/capacity | None |

### Reference transfer and queues

Admission creates one reference, retain creates another, and release ends one.
Transferring the same reference from publisher to queue and then consumer leaves
its count unchanged. A failed ordinary Full/Closed admission leaves it with the
publisher until a surrounding protocol disposes it.

This arena does not wrap queue_step. Existing interruption/reset operations
return removed counts without enumerating handles; a composition must enumerate
and release victims or restrict those operations. The lifecycle composition's
normal uninterruptible output profile avoids interruption filtering and exposes
no blanket discard API. Its explicit failed-terminal/retirement release effects
can be consumed with op3. A successful OS write is separate from queue admission.

### Pending I/O and retirement

A lease adds an independent immutable-body pin, not another ordinary reference.
Only one attempt may be pending per lease. Issuing it selects a bounded suffix
and allocates a new attempt ID. Another issue or explicit lease release while
pending returns Busy.

A matching actual completion settles the attempt:

- A positive count advances exactly that many bytes, bounded by the requested
  count. Full completion retires the lease.
- EINTR/EAGAIN settle the attempt without progress and retain the suffix. Retry
  requires a newly identified attempt.
- A zero result for a nonempty range is an I/O failure with diagnostic errno 5.
  Other negative Linux errno values terminate the lease.
- Old/wrong tokens cannot settle another attempt. Counts larger than requested
  or signed results below -4095 are invalid.

Cancellation without an outstanding attempt retires the lease immediately.
Cancellation with pending I/O records intent and retains bytes, offset and
attempt ID. Repeated cancellation there is idempotent. Only its matching actual
acknowledgement can settle the attempt. A positive result after cancellation
still counts; its remaining suffix is then abandoned. If it completes the whole
lease, disposition is Complete while the cancellation flag remains visible.
EINTR/EAGAIN after cancellation settle and retire the suffix without retry.

A payload retires only after both references and lease pins reach zero. HIA then
scrubs the admitted bytes, clears the slot and allows reuse under a fresh handle.
Last-reference release cannot scrub pending storage. Retiring one lease cannot
release bytes pinned by another. Snapshotting a pinned-only object does not
resurrect an ordinary reference.

Acknowledgement is a private effect fact. The carrier must supply a real result;
this ABI cannot prove arbitrary foreign code told the truth. Tests distinguish
controlled owner results from physical Linux writes.

Pending leases do not relax the compiler's exclusive borrowed-buffer contract.
Owner calls remain serialized with accesses to backing regions. Current controls
perform synchronous nonblocking syscalls and then acknowledge their settled
results. Concurrent DMA, arbitrary simultaneous thread reads against a whole
mutable storage argument, and a general async executor are not qualified.

## Successful response

Responses are 32 little-endian u64 words:

| Words | Meaning |
|---|---|
| 0–3 | Operation, payload handle, lease ID, attempt ID |
| 4–6 | Profile, kind, public frame ID |
| 7–8 | Storage offset relevant to this observation, complete body length |
| 9–10 | Remaining ordinary references and lease pins |
| 11–13 | Lease progress, original lease length, cancellation requested |
| 14–15 | Lease disposition, payload retired by this operation |
| 16–18 | Profile arguments; arena snapshot instead reports slots/capacity/lease slots |
| 19 | Pending attempt length, zero after settlement |
| 20–23 | Live payloads, live leases, retired payloads, retired leases |
| 24–26 | Actual result bits, terminal/cancellation errno, abandoned suffix for this operation |
| 27–28 | Cumulative acknowledged and abandoned lease bytes |
| 29–31 | Arena identity, free payload slots, free lease slots |

Disposition 0 means active/no lease retirement, 1 Complete, 2 Cancelled, 3 I/O
failure, 4 explicitly released with no pending attempt. Retired identifiers and
metadata are historical observations; they cannot access recycled storage.

For Issue, words7/19 describe the admitted attempt range. ACK preserves its
original word7 offset while word11 gives updated progress. Use a new Issue
response for the next range. An offset grants no ownership without a live
reference/lease.

Byte counters describe leases, so separate leases over the same body contribute
separately. They saturate at u64::MAX. They do not attest to unique-byte delivery,
durability or playback.

## Status and atomicity

Borrowed calls return ABI status in high32 and owner status in low32. Every
nonzero owner result preserves all mutable arguments, including the identity
source and response.

| Owner result | Meaning |
|---|---|
| 0 | Success |
| 0x80000001 | Invalid request/range/parameters or reinitialization |
| 0x80000002 | Insufficient required extent or body exceeds slot capacity |
| 0x80000003 | Payload or lease slots full |
| 0x80000004 | Stale/unknown handle, lease or attempt |
| 0x80000005 | No ordinary reference remains |
| 0x80000006 | An attempt is still pending |
| 0x80000007 | Profile/format rejected |
| 0x80000008 | Identity or reference count exhausted |
| 0x80000009 | Invalid required owner/identity state |

ABI statuses remain 1 excessive extent, 2 null nonempty range, 3 pointer
overflow, 4 overlapping mutable/borrowed ranges. These numeric checks do not
prove allocation liveness. Copy calls preserve output on failure and owner
state on success.

## Qualification

```sh
python3 -I -B hia/tools/build.py \
  --hepta /path/to/pinned/Hepta --module runtime/payload_arena \
  --output /tmp/pipecat-payload-build

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-payload-build \
PIPECAT_PAYLOAD_REPORT=/tmp/pipecat-payload-execution.json \
python3 -B hia/tests/test_payload_arena_native.py
```

The ordinary full-tree verifier discovers these tests automatically. Existing
UTF-8/JSON Value HIA functions are composed through the normal source-bound
builder. Compiler lock and direct-native gates remain intact; no new assembly
or Rust runtime is introduced.

The 11 mandatory tests cover admission copies, immutable storage, reference
ordering, scrubbing, stale/recycled handles, shared-domain identities, all six
profiles, invalid UTF-8/PCM/JSON, capacity/ranges, 1 MiB storage, maximal metadata
configuration, synthetic counter/refcount exhaustion, and atomic foreign-buffer
refusals.

They also exercise multiple leases, final reference release while pinned,
partial progress, fresh retry IDs, EINTR/EAGAIN, zero/fatal results, stale
acknowledgements, cancellation while pending, and completion after cancellation.
An independent immutable-object model drives **4,096 transitions**, comparing
complete response records, stored bytes, slot scrubbing and nonreused IDs.

Two tests use real nonblocking pipes. An 8,192-byte admitted body yields an
actual 4,096-byte write. One case later observes actual EAGAIN after cancellation;
the other acknowledges a positive write after cancellation was already recorded.
Both retain the suffix until its matching result and then account for exactly
4,096 acknowledged plus 4,096 abandoned bytes.

Python reference objects and POSIX calls are test harnesses. Production storage
and ownership transitions execute in HIA. These controls do not establish
integrated queue publication, an async runtime, all Frame payload equivalence,
or whole-project HIA replacement.

[frames]: ../../rust/crates/pipecat-core/src/frames.rs
[payloads]: ../../rust/crates/pipecat-core/src/frame_payloads.rs
[queue]: ../../rust/crates/pipecat-core/src/queue.rs

