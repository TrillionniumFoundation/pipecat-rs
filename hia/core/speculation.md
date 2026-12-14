# Native speculation transition and admission kernel

`speculation.hia` implements the serialized state transitions and admission
predicates of [`speculation.rs`](../../rust/crates/pipecat-core/src/speculation.rs).
It preserves Pending, Confirmed, Released and Cancelled, the single inference
claim, retained confirmation context, one admission binding, tool-intent
withdrawal, owner-drop cancellation, and the causal/health checks at confirmation
and effect admission. All decisions execute in direct HIA machine code.

The module is a state kernel. It does not allocate or reference-count native
capabilities, own context payload memory, provide mutex/watch synchronization,
schedule futures, or poll an external effect. Those responsibilities remain
with the native runtime integrating this private interface. In particular,
this is not an implementation of the async `run_effect` executor.

## Ownership and synchronization

One speculation identity has one shared mutable state allocation. Cloned
capabilities must refer to that allocation; copying its bytes to create another
identity would defeat single-use inference and is outside the contract. Calls
sharing the allocation are serialized. The integrating owner retains the state
and all admitted handles until the corresponding release event is consumed.
Initialize only a fresh allocation; cancel and release retained resources
before retiring an existing one.

The operation dispatcher is private. Only the transcript owner may confirm;
the runtime supplies genuine captured contexts, generations, current health
and queue observations. Numeric operation codes and opaque integer handles do
not create unforgeable capabilities. Public JSON or protobuf data must not be
allowed to select these operations or manufacture a native verdict.

Cancellation is terminal and also applies after confirmation or release.
Dropping the transcript owner must invoke OwnerDrop even when capability clones
remain. A true confirmation transfers the optional context handle to this
state. A failed confirmation leaves the offered handle with its caller, which
must release it if its calling convention consumed the argument.

The effect predicate must be rechecked at each cancellation-safe future poll,
using actual current observations. A successful check cannot undo an effect
whose poll was already admitted. The caller supplies the observation/locking
discipline; an integer snapshot is not a lease on remote I/O.

## ABI

All records use unsigned 64-bit little-endian words and allow unaligned buffers.
Borrowed exports return a uint64 result: high 32 bits are the shared foreign
buffer ABI status, low 32 bits the Core result. Each borrowed range is bounded
by 1 MiB.

| Entry | Inputs and output |
| --- | --- |
| `speculation_state_bytes()` | Scalar result 1664 |
| `speculation_init(state:mutbuf)` | Initializes the first 1664 bytes; preserves a larger allocation's tail |
| `speculation_step(request:readbuf, source:readbuf, state:mutbuf, response:mutbuf)` | One serialized transition or query; request/response each require 96 bytes |

Core result 0 means the operation was evaluated. Its boolean result is response
word 0. Result 4 means invalid request, short request/response/source, or source
identity mismatch; result 5 means invalid state. Both preserve all mutable
bytes. Initialization returns 4 for short state. Successful steps overwrite
exactly 96 response bytes and preserve its tail.

### Request

| Word | Meaning |
| --- | --- |
| 0 | Operation, from the table below |
| 1–2 | Confirmed-context presence (0/1) and opaque handle |
| 3 | Admission ProcessorContext handle |
| 4–5 | Admission runtime identity and processor index |
| 6–7 | Captured local generation presence (0/1) and value |
| 8–10 | Health generation: usability (0/1), transition revision, restoration generation |
| 11 | Number of inherited origins when binding, 0–64 |

Fields unused by an operation are ignored. Bind uses words 3–11 and a `source`
record per inherited origin: runtime identity, processor index, captured queue
generation. It retains their order. The ABI has an explicit limit of **64
inherited origins**; it rejects a larger list without truncation. This is a
bounded native profile, not a claim that Rust's internal context vector has
the same bound.

Confirm and AdmitsEffect use request words 8–10 as current health. When the
binding has a local generation, `source` contains one current observation for
the bound local runtime/index followed by one for each retained inherited
origin, in that order. Each record is runtime identity, processor index, current
queue generation. The identities must exactly match the binding, and all
observations must fit before any state change is made.

| Op | Operation | Boolean result |
| --- | --- | --- |
| 1 | Confirm, optionally with a context handle | True only for a fresh Pending capability |
| 2 | Cancel | True only on the first transition to Cancelled |
| 3 | ReleaseAfterBoundary | True only for Confirmed → Released |
| 4 | ClaimInference | True once, provided the capability is not Cancelled |
| 5 | BindAdmission | True once after ClaimInference, provided it is not Cancelled |
| 6 | AdmitToolIntent | Pending cancels and returns false; Confirmed/Released return true |
| 7 | AdmitsEffect | Requires Released, a fresh bound admission and captured usable health |
| 8 | Snapshot | True; no mutation or notification |
| 9 | OwnerDrop | Same terminal transition as Cancel |

Confirmation may arrive before the inference context. ClaimInference and
BindAdmission therefore remain possible after confirmation or release. Neither
operation sends a state-change notification. Release alone does not create an
admission, and a confirmed tool intention does not open the effect gate before
the matching stop boundary has been forwarded.

### Response

| Word | Value |
| --- | --- |
| 0 | Operation result, 0 or 1 |
| 1 | Status: Pending 0, Confirmed 1, Released 2, Cancelled 3 |
| 2 | Inference already claimed, 0 or 1 |
| 3–4 | Retained admission presence and ProcessorContext handle |
| 5–6 | Retained confirmed-context presence and handle |
| 7 | Send a state-change notification, 0 or 1 |
| 8–9 | Admission released by this operation: presence and handle |
| 10–11 | Confirmed context released by this operation: presence and handle |

Presence is independent of handle value, including handle zero. Release records
transfer resource-retirement work to the caller; this module does not run a
destructor or free a payload. Repeated cancellation produces no duplicate
release event. ClaimInference remains consumed after cancellation.

## Freshness details

The native predicate follows `ProcessorContext::source_is_stale`: a current
local or inherited queue generation greater than its captured generation is
stale. When the captured local generation is absent, the predicate also ignores
inherited queue generations; callers need not supply queue observations in
that case. It does not add an independent runtime-finished check absent from
this original predicate.

All three health fields must match. A redundant explicit health restoration
therefore invalidates an older admission even if usability and transition
revision did not change. A stale confirmation cancels the prediction and
releases its admission. A stale effect check returns false while preserving
the current speculation state. A matching unusable health generation can be
confirmed, but never admits an effect.

## Verification

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta PYTHONPATH=hia/tests \
  python3 -m unittest test_core_native.SpeculationNativeTests -v
```

Nine native tests cover independent object-model comparison for 8,000
transitions, shared-handle single-use behavior, confirmation before binding,
pending tool cancellation, owner drop in every phase, payload release events,
each health-generation field, absent local generation, ordered inherited
origins, all 64 origins, full-width epochs, invalid state/request/source
rejection, output tails and allocation canaries. These tests exercise the
serialized contract and do not qualify a live async effect carrier.
