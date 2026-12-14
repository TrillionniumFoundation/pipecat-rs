# Composition lifecycle: native membership owner

This first bounded slice ports lifecycle membership and direct-owner admission from
`rust/crates/pipecat-core/src/pipeline.rs` (`Pipeline::start`) and
`rust/crates/pipecat-core/src/pipeline_lifecycle.rs`
(`LifecycleGroup`, `LifecycleOwner`, `Runtime::owned_admission`).
The emitted `hia/core/pipeline_lifecycle.hia` contains the transition logic.
Its tests call the compiled native entry points through the source-bound HIA
loader. No Rust runtime, Python transition fallback, or wrapper is called by
these entry points.

## Implemented behavior

A new composition contains its root and an ordered list of child runtime
records. A child can register only through a live, unfinished direct owner in
the same unsealed composition. Owner identity and processor index are both
checked. A display name cannot establish ownership. An ancestor's finished
state is not substituted for the direct owner's state: a running child can
register its own child before its supervisor observes a finished root.

Each registration prunes records whose runtime has disappeared or whose cleanup
is complete, retaining the order of all remaining members. A finished runtime
without completed cleanup remains in the membership count. The original limit
is exactly 4096 retained group members, including the root until the root is
pruned. A caller may select a smaller child-record capacity; this introduces a
second explicit bound. With capacity 4096, a pruned root permits all 4096 slots
to contain descendants.

A private observation operation records worker state, completed cleanup and
weak-runtime liveness. Cleanup and disappearance are irreversible. Worker
states are Starting (0), Running (1), Ended (2), Stopped (3), Cancelled (4) and
Failed (5). Failure may replace an already finished state, as the original
cleanup failure path does. A nonfailure terminal state cannot replace a
different terminal state. These observations are facts supplied by the runtime
owner; setting a cleanup bit is not a request to run cleanup.

Sealing is irreversible and blocks registrations and owned admission.
The ownership predicate itself does not test the destination's accepting or
finished flags; it matches the original direct-owner predicate. The live
destination must still exist. The caller must separately apply the sender's
frame, causal freshness, terminal, queue and backpressure rules.

## Native interface

All integer fields are unsigned 64-bit values unless the return type says
otherwise. Borrowed exports return the direct ABI's 64-bit result, with the ABI
status in the high 32 bits and the following native status in the low 32 bits.

| Native status | Meaning |
|---|---|
| 0 | Operation accepted, or owned-admission predicate true |
| 1 | Child-record capacity or original 4096-member limit reached |
| 2 | Missing/closed owner or runtime, or owned-admission predicate false |
| 4 | Invalid argument or insufficient output/state extent |
| 5 | Invalid private-state header |

`lifecycle_state_bytes(capacity) -> u64` returns `384 + 192 * capacity`
for capacities 0 through 4096, otherwise zero.

| Export | Arguments after borrowed state | Result |
|---|---|---|
| `lifecycle_init` | capacity, root identity, processor count, timeout ns, initial clock ns | Initialize private state; root and processor count must be nonzero |
| `lifecycle_register` | owner identity, owner processor index, new identity, processor count, timeout ns | Prune and append a member |
| `lifecycle_observe` | identity, worker state, cleanup-complete 0/1, weak-alive 0/1 | Record private runtime facts |
| `lifecycle_seal_membership` | none | Seal registration and owned admission |
| `lifecycle_owned_admission` | destination identity, source identity, source processor index | Evaluate direct-owner identity predicate |
| `lifecycle_snapshot` | identity, borrowed mutable output | Write exactly 256 snapshot bytes |

The caller allocates runtime identities from a private, strictly increasing
nonzero sequence. The module requires each admitted identity to exceed the
largest previously admitted identity, including pruned identities. This is an
explicit finite native ABI policy preventing stale identity reuse; it is not
string matching or a public authentication protocol. Sequence exhaustion
requires a new owner instance. A failed registration does not consume an
identity.

Invalid arguments and malformed-state-header errors leave state and output
unchanged. Registration that returns full may already have pruned completed or
disappeared members, just as the original registration prunes before checking
the count. The snapshot of an unknown identity succeeds with a presence bit of
zero and a zeroed runtime record.

### Snapshot layout

The output is 32 little-endian u64 words. Words 0–7 are: child capacity, retained
child count, root-membership bit, sealed bit, total membership count, largest
admitted identity, requested-record presence bit, initial clock ns. Words 8–31
are the selected runtime's 24-word record.

The record fields are identity, owner identity, owner processor index, processor
count, worker state, accepting bit, ending-present bit, ending-start ns,
shutdown timeout ns, staged-terminal-present bit, terminal handle, terminal
target state, local-failure-present bit, local-failure code, cleanup-complete
bit, pending-policy bit, all-queues-idle bit, all-controls-empty bit, weak-alive
bit, nodes-closed bit, queues-closed bit, actual-terminal-published bit,
retained-by-root bit and publication-attempted bit. Lifecycle fields outside
this membership slice are initialized but do not yet have transition behavior.

Private storage consists of a 24-word header, the root's 24-word record, and
`capacity` consecutive 24-word child slots. The retained prefix of child slots
is in registration order. Pruned tail bytes are private scratch, not live
records. Callers must not edit this storage or treat reserved fields as a stable
external serialization. Extent and header checks do not turn it into an
untrusted-input parser.

## Caller obligations and current boundary

All calls for a composition must occur while its caller holds the same admission
lock used for worker-state and weak-liveness observations. Actual processor
contexts supply private runtime identities and indexes. The caller owns the
records' external runtime objects, weak-reference upgrades, processors, queue
locks and notifications. Native memory ranges must satisfy the direct ABI's
non-overlap and extent requirements.

This batch does **not** yet implement terminal staging, drain detection,
descendant publication, publication acknowledgement, cleanup waiting, failure
propagation or shutdown deadlines. The timeout, clock and lifecycle fields are
reserved for the following owner extension. The seal operation is a private
membership transition; it does not prove that the composition has drained.

## Qualification

Run:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/hia-toolchain \
PYTHONPATH=hia/tests python3 -m unittest test_pipeline_lifecycle_native -v
```

The suite exercises direct native receipt claims, initialization, identity and
processor checks, missing/finished/disappeared owners, irreversible sealing,
ordered pruning, cleanup distinctions, both capacity limits, completed-root
pruning, atomic invalid input, canaries, and 1500 transitions against an
independent ordered-membership model. The exact 4096-member case uses actual
native registrations, not patched state or a smaller surrogate bound.
