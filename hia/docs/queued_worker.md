# Native queued byte worker

`runtime/queued_worker.hia` joins the existing native
[owned composition](owned_composition.md), immutable payload arena and lifecycle
commit owner to a standalone Linux x86-64 byte-stream worker. It admits actual
input bytes, publishes an opaque body to a native queue, dequeues it, leases
its immutable storage, copies each admitted attempt into a private syscall
request, and settles that attempt using the returned count or errno.

This is a bounded sequential worker profile. It does not replace arbitrary
Pipecat processors, all typed Frame payloads, concurrent task scheduling,
network protocols, provider sessions, model inference or audio devices.
`NATIVE_EFFECT_RUNTIME`, `FRAME_AND_PIPELINE_PARITY` and whole-project
rewrite remain open.

## Native ownership and the separate carrier

The HIA object uses the existing locked direct backend, with no generated C,
Rust, LLVM or assembler. It calls the unchanged HIA
`core/owned_composition` dependency, which owns the queue, lifecycle and
payload-arena transitions.

The separate [carrier](../runtime/queued_worker_carrier.S) performs nonblocking
reads, writes, polling, monotonic clock observations, cancellation reads and
closes. It also supplies the backend's ordinary allocation and memory
operations. Allocations use bounded anonymous Linux mappings; no C or Rust
runtime is linked. The complete ELF is statically linked, with no dynamic
interpreter or unresolved symbols.

Build and test drivers are Python. They do not provide callbacks to the running
executable. The carrier is assembly, so the complete program is **not
whole-program HIA**. The build receipt records that distinction.

## Supported profile

| Resource | Bound |
|---|---:|
| Runtime identities | Root 1 and one child 2 |
| Processor count per runtime | 1 |
| Normal queue slots per runtime | 2 |
| Payload slots | 4 |
| Immutable bytes per slot | 4096 |
| Concurrent payload leases | 1 |
| Pending external operations | 1 |
| Worker state | 512 bytes |
| Shared private ID source | 16 bytes |
| Payload storage | 16384 bytes |
| Request record including byte copy | 4160 bytes |
| Observation record | 64 bytes |
| Final report | 512 bytes |
| Accepted absolute timeout | 1–60000000000 ns |

`pc_queued_worker_composition_bytes()` returns the exact required composition
state size. The standalone carrier reserves 65536 bytes for it; the unused
tail is not expanded capacity.

A positive input read produces opaque body profile 1, kind 13. This associates
immutable bytes and a frame ID with a kind; it does not prove complete typed
TextFrame semantics or valid UTF-8. The byte worker does not interpret text content.

## Data path

For each nonempty read, HIA:

1. Copies admitted bytes into a new arena body with one caller reference.
2. Sends that reference to the child's actual output queue and dequeues it.
   Queue result, original frame ID and immutable handle must agree.
3. Begins a storage lease and releases the caller reference. The body now has
   zero ordinary references and one live lease.
4. Issues a fresh attempt ID, copies that attempt's remaining bytes from the
   native arena into private request storage, and requests a syscall.
5. Settles that exact attempt using the carrier observation. Only positive
   counts advance the acknowledged offset.

Short writes keep the same body and lease. Every retry gets a new attempt ID
and external operation sequence. EAGAIN waits for output/control readiness;
EINTR retries without changing the absolute deadline. A zero write for a
nonempty attempt is an I/O failure. Input is not read while a body is leased.

The final successful write causes actual arena retirement and byte scrubbing.
Cancellation and fatal write errors account only the unfinished admitted
suffix as discarded. Unread upstream bytes are not counted as admitted.

This profile copies leased bytes into request storage. It is not zero-copy I/O.
That allocation and its copy remain private and live through the synchronous
external operation, which settles before the next operation is dispatched.

## EOF, cancellation and cleanup

On input EOF, HIA admits and stages two genuine terminal payloads: a root
EndFrame reason body and a child StopFrame unit body. The lifecycle owner
publishes the child's terminal first. The worker dequeues and releases it,
acknowledges child cleanup, and only then allows root terminal publication.
It dequeues and releases the root terminal before channel retirement.

Cancellation, deadline and I/O failure do not fabricate graceful terminals.
They stop child and root lifecycle, release any lease whose attempt has
already settled, and acknowledge child cleanup. No asynchronous operation is
forgotten: this carrier has only one synchronous syscall in flight.

Root cleanup is acknowledged after input, output and control close observations
have settled. Runtime disappearance releases remaining ownership accounts.
Final arena statistics must show zero live bodies and leases before reporting.

Close is never retried, including EINTR: the descriptor may already be retired.
A close error changes otherwise successful EOF to I/O failure. Cancellation
and deadline reasons remain preserved with the last observed errno.

## Private carrier contract

| Descriptor | Meaning |
|---|---|
| 0 | Input byte stream |
| 1 | Output byte stream |
| 3 | Cancellation control; one byte requests cancellation |
| 4 | Trusted best-effort terminal diagnostics |

The launcher supplies live, exclusive descriptors. The carrier makes all four
nonblocking and ignores SIGPIPE so a broken output becomes EPIPE. Its no-op
SIGUSR1 handler omits SA_RESTART; tests use it to interrupt a real poll.

The standalone timeout is a fixed one-second constant. No input JSON, argument
or environment value selects descriptors, operations, state addresses, handles,
sequences or deadlines.

Control EOF retires descriptor 3 without cancelling data. Simultaneously ready
cancellation and data favor control. A fresh monotonic-clock observation gates
the following operation; a reached absolute deadline precedes cancellation.

Descriptor 4 receives one nonblocking best-effort write after ownership settles.
A full or broken diagnostic channel cannot keep payloads alive or change their
acknowledgements. This report is not a durable audit log.

## Owner ABI

```text
pc_queued_worker_composition_bytes() -> u64
pc_queued_worker_storage_bytes() -> u64
pc_queued_worker_init(config: readbuf, worker: mutbuf, ids: mutbuf,
                     composition: mutbuf, storage: mutbuf,
                     request: mutbuf) -> u32
pc_queued_worker_step(worker: mutbuf, ids: mutbuf, composition: mutbuf,
                     storage: mutbuf, result: readbuf, source: readbuf,
                     request: mutbuf, report: mutbuf) -> u32
```

Config holds one little-endian u64 timeout. Initialization is once-only; a
live worker, existing composition magic or initialized ID source is refused.
Caller allocations must remain live and mutually disjoint throughout work.

The borrowed wrapper returns u64: high32 ABI status, low32 owner status.
All borrowed extents are capped at 1 MiB.

Each request begins with eight little-endian u64 words:

```text
[operation, sequence, logical_channel, byte_offset, byte_length,
 readiness_interest, poll_timeout_ms, exit_code]
```

For writes, the attempt copy starts at byte 64. The owner currently uses zero
request byte offset. Each result has eight words:

```text
[operation, sequence, signed_syscall_result_bits, monotonic_ns,
 readiness_observation, 0, 0, 0]
```

| Operation | Effect |
|---:|---|
| 1 | CLOCK_MONOTONIC observation |
| 2 | Input read, at most 4096 bytes |
| 3 | Output write of the admitted attempt |
| 4 | Poll selected channels |
| 5 | Read one cancellation byte |
| 6 | Close one logical channel |
| 7 | Diagnostic write and exit; no next observation |

Logical channels 0, 1 and 2 map to descriptors 0, 1 and 3. Channel 3 reports.
Readiness bits are input 1, output 2, control 4 and invalid descriptor 8.

Stale operation/sequence, impossible counts, nonzero reserved result words,
unexpected readiness, backwards/overflowing clocks, reinitialization and
short-buffer checks reject before changing ownership. The ABI separately
rejects excessive extent, null nonempty range, pointer overflow and mutable
aliasing. Numeric guards do not establish allocation provenance.

Preflight failures are atomic. Internal allocation or private invariant failure
is a different class: earlier composed substeps may already be accepted. The
carrier aborts with exit 70 on nonzero owner status and does not claim successful
HIA cleanup for that path.

| Owner result | Meaning |
|---:|---|
| 0 | Accepted and next request published |
| 0x80000001 | Invalid initialization/observation |
| 0x80000002 | Required extent too short |
| 0x80000009 | Inconsistent private composition |
| 0x8000000A | Entry scratch allocation failed |
| 0x8000000B | Internal composed-operation fault |

## Terminal report

The report is a 64-word copy of final state with magic
`0x5043515752505431`. Reserved words remain zero.

| Words | Meaning |
|---|---|
| 1–3 | Phase, terminal operation and final sequence |
| 5–8 | Timeout, absolute deadline, first/latest monotonic observations |
| 9–11 | Retired-channel mask, reason and last errno |
| 13–17 | Active body/lease/attempt/length/offset; all zero at completion |
| 19–21 | Admitted, acknowledged and discarded bytes |
| 22–28 | Read/write/partial/EAGAIN/EINTR/poll/clock counts |
| 29–31 | Admitted, dequeued and retired data bodies |
| 32–33 | Root/child terminal handles, when gracefully emitted |
| 34–36 | Staged, published and retired terminal counts |
| 37–39 | Child/root cleanup and graceful flags |
| 42–45 | Child publish/cleanup and root publish/cleanup serials |
| 46–49 | Leases admitted/retired, ordinary releases, cancellations |
| 51–52 | Attempt and close counts |
| 58–59 | Actual arena body and lease retirements |
| 61 | Nonempty readiness observations |
| 62–63 | Internal error and private version |

Ordinary terminal reports enforce byte conservation, equal admitted/dequeued/
retired data bodies, equal admitted/retired leases, equal published/retired
terminals, and actual arena retirement totals equal to the observed data,
terminal and lease totals. Both cleanups are complete and channel mask is 7.

Graceful EOF adds two distinct terminal payloads and
`child_publish < child_cleanup < root_publish < root_cleanup`.

| Reason | Exit |
|---|---:|
| Graceful EOF | 0 |
| Cancellation byte | 125 |
| Deadline | 124 |
| I/O, clock or close error | 74 |
| Startup, owner invariant, allocation or compiler trap | 70 |

## Reproduce

```sh
python3 -I -B hia/tools/build_queued_worker.py \
  --hepta /path/to/pinned/Hepta \
  --output /tmp/pipecat-queued-worker-build
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
python3 -B -m unittest discover -s hia/tests -p 'test_queued_worker_native.py' -v
```

The builder also accepts `--native-output` from a full native build.
It binds exact source/dependency/compiler receipts, owner imports/exports,
carrier bytes, assembler/linker identities and final executable hash. Static
ELF gates forbid dynamic interpreter, unresolved symbols, executable stack and
writable/executable load segments. Build status remains
`NATIVE_LINKED_NOT_EXECUTED`; execution must pass separately.

Whole-tree verification discovers this module and its tests. Standalone
qualification requires Linux, GNU as/ld, nonblocking pipes and UNIX sockets,
signals, process spawning, and procfs access to the test's own child. Missing
prerequisites fail; they do not silently skip acceptance cases.

## Qualification coverage

The suite has 23 tests: 11 direct owner tests, one static artifact/receipt gate,
and 11 mandatory standalone process cases.

| Executed case | Required observation |
|---|---|
| Two 4096-byte bodies and a one-page output pipe | Real EAGAIN, exact output, two native queue admissions/dequeues and graceful terminal retirement |
| 4096-byte body and a primed small UNIX stream socket | Real positive short write, retained suffix, EAGAIN, eventual exact output |
| Cancellation with the second body blocked | Only acknowledged first-body bytes delivered; second body and lease actually retired |
| Cancellation after a socket short write | Reported written count equals independently observed socket bytes; the remaining suffix is discarded exactly once |
| Absolute deadline while output is blocked | Real CLOCK_MONOTONIC reaches the original deadline, exit 124, no reset on progress |
| SIGUSR1 interrupts a sleeping poll | A new blocked poll is observed before cancellation; at least one EINTR is recorded |
| Control pipe EOF | Data continues and both graceful terminals are delivered internally |
| Broken output pipe | Real EPIPE settles its attempt, retires the body and returns exit 74 |
| Cancellation and input both ready | No data admission precedes cancellation |
| Full diagnostic pipe | Exact output and exit 0 without waiting for report delivery |
| 65536-byte input | At least 16 body generations reuse the four-slot arena without retained ownership |

A one-page pipe does not establish short writes for this profile: its 4096-byte
attempts are within PIPE_BUF. The socket cases deliberately prime a small
AF_UNIX stream send buffer, then observe a real partial kernel write. They do
not replace the carrier's counts with scripted results. The direct-owner tests
separately cover invalid/stale observations, zero writes, artificial close
errors, bounds/alias guards, and a 256-body randomized offset/attempt reference.

Set `PIPECAT_QUEUED_REPORT=/tmp/queued-worker-execution.json` when running the
suite to retain the standalone case observations, source/dependency identities,
compiler lock, owner/carrier hashes and final executable hash. The report
records whether all required standalone cases completed, while the unittest
exit status remains the gate for the entire 23-test suite. The full-observer
case deliberately has no delivered ownership report and records only its
observed output and exit.
