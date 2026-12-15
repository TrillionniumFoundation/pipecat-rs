# Toolchain boundaries for the whole-application rewrite

Review date: 2026-12-14. The application lock remains
dafd797f12c3175241d5977166a243db51b2cea7. The separately reviewed upstream
snapshot is 29ce89eda8ecfaf914f458db23f361bee2314cf7, three commits ahead.
The [exact comparison](https://github.com/TrillionniumFoundation/Hepta/compare/dafd797f12c3175241d5977166a243db51b2cea7...29ce89eda8ecfaf914f458db23f361bee2314cf7)
adds an owned-executable allocator and ARM proof fixes. It does not provide
the floating-point or general OS interfaces required by the remaining
Pipecat application boundaries.

Observed controls are retained in
[toolchain_capabilities.json](toolchain_capabilities.json). This is a
capability audit, not complete upstream compiler qualification.

## Follow-up at upstream main `167e21a`

A later source inspection on the same review date read upstream snapshot
`167e21a84ee86a46d62b0c9ec600eb25cfb42e14`. The exact three-file scope,
SHA256 values and declarations are retained in
[toolchain_current_interfaces.json](toolchain_current_interfaces.json).
The public Core v8 opcode contract still declares integer scalars and
`alloc/read/write/trap` effects. The owned executable profile remains a fixed
stdin/stdout filter with internal allocation. The ordinary selfhost object
adapter rejects `foreign_buffer_exports` and requires scalar exports.
These public profiles still lack the general descriptor, network and task
interface needed by the outstanding application runtime.

This follow-up is source inspection only. The older executed probes below were
not rerun on this new commit; no compiler upgrade is qualified by these reads.
The application lock remains `dafd797f12c3175241d5977166a243db51b2cea7`.

## Native arithmetic

The reviewed [closed instruction contract](https://github.com/TrillionniumFoundation/Hepta/blob/29ce89eda8ecfaf914f458db23f361bee2314cf7/hepta/hia_opcodes.py)
has integer scalars, booleans, unit, buffer owners, chains and borrowed byte
views. It has no f32/f64 types or hardware floating arithmetic, conversion,
comparison or square-root opcodes. Legal effects remain alloc/read/write/trap.

Public admission probes rejected f32 and f64 with E_HIA_TYPE, float.add and
syscall with E_HIA_OPCODE, effects(io) with E_HIA_EFFECT, and an external write
call with E_HIA_CALL. Positive controls built through the ordinary public
direct backend and executed: addone(41) returned 42 and a newly allocated byte
was zero. No verifier, ABI or selection control was bypassed.

Pipecat therefore implements its floating behavior with explicit HIA integer
algorithms. Both numerical behavior and actual application throughput require
qualification. Updating only to the reviewed snapshot would not replace these
algorithms with hardware floating-point instructions.

## OS effects and selfhost interfaces

The upstream [owned executable profile](https://github.com/TrillionniumFoundation/Hepta/blob/29ce89eda8ecfaf914f458db23f361bee2314cf7/docs/HIA_SELFHOST_OWNED_EXEC.md)
now emits fixed mmap/munmap sequences for internal owners in selfhost_exec
output. Its executable shell is a fixed stdin/stdout filter. This is a real
allocator improvement, but it does not expose general syscall IR, arbitrary
descriptor operations, path opening, persistent storage or HTTP.

The ordinary direct shared/object route retains closed libc imports. The
ordinary [public selfhost object route](https://github.com/TrillionniumFoundation/Hepta/blob/29ce89eda8ecfaf914f458db23f361bee2314cf7/hepta/hia_program_selfhost.py)
has scalar public exports and does not accept the application's current general
borrowed-buffer public ABI. See the upstream
[profile documentation](https://github.com/TrillionniumFoundation/Hepta/blob/29ce89eda8ecfaf914f458db23f361bee2314cf7/docs/HIA_PROGRAM_SELFHOST_BUILD.md).

The allocator change cannot replace the explicit queued-worker assembly
carrier. That carrier supplies descriptor I/O, readiness, monotonic clocks,
signal/error outcomes and process termination around the HIA owner. It remains
a separately executed and declared boundary.

## Scope and remaining requirements

The review copied the 274-file pinned compiler closure into a new temporary
snapshot, applied intersecting upstream changes and required added resources,
and checked fetched Git blob identities. This selected package was not a full
upstream checkout. Complete cold selfhost replay was not executed. Source
declarations do not replace that execution, and the application lock was kept.

Whole-application acceptance still requires:

1. Qualified numerical implementations and measured throughput, or a legal
   upstream floating profile with its own qualification.
2. A declared OS-effect/backend interface covering application I/O and task
   ownership while retaining admission and resource checks.
3. A qualified selfhost route for the application's required public interfaces
   and complete exact-source cold replay before changing selfhost claims.
4. Executed provider, physical-device, browser and deployment scenarios after
   those interfaces are composed.

These requirements stay in the existing migration gates. This review marks no
crate complete and does not permit retirement of the original implementation.
