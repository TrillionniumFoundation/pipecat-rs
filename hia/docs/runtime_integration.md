# Native effect integration boundary

The existing HIA state engines can become the policy owners of a native service.
The Pipecat build now supplies an executed [single-channel OS effect
slice](effect_runtime.md) with a direct HIA owner and explicit Linux assembly
carrier. Full frame/payload ownership, asynchronous tasks, provider clients and
live transport integration remain incomplete.
Another repository contains concrete native mechanisms worth adapting; its
existence does not qualify them as a Pipecat implementation.

## Inspected sources

This read-only review uses `hepta-runtime` commit
`240778b335d580d9a816acd7b0037536a3f6600d`. The checkout continued changing during
the review, so links below select this exact source revision. No Runtime source
or qualification record was changed. This review did not rebuild or execute its
native service.

| Existing mechanism | What the source establishes | Pipecat work still required |
|---|---|---|
| [Runtime task host ABI][task] and [SDK request queue ABI][sdk] | Private request generations, retained continuations and buffer ownership, cancellation interest, response claims, and drain state are explicit. Handler completion and cancellation-map removal are separate events. | Define Pipecat task/frame ownership and cancellation rules; connect native queue/turn/audio state to them. The SDK owner explicitly excludes a worker executor, outgoing requests, subscriptions, transport writes, and production activation. |
| [Task send carrier][send] | Real Linux `write`, `clock_gettime(CLOCK_MONOTONIC)`, and `poll` calls drive progress. A positive OS write is required before acknowledging bytes; `EAGAIN` retains pending state. The clock does not advance by synthetic test ticks. | Implement a carrier for Pipecat channels and bind its effect results to the correct generation and retained buffers. The existing stdio task host is a development graph, not a generic ready-to-link Pipecat event loop. |
| [Effect owner fence][fence] | HIA owns private admission/fence state through explicit borrowed buffers. Native process/I/O sources separate policy decisions from the mechanical syscall boundary. | Define unforgeable ownership at the private ABI. Public JSON fields must not select descriptors, internal operation tags, state buffers, or generations. |
| [Read-only I/O builder][io] and [shell process builder][process] | HIA policy and packer images can produce Linux x86-64 ELF executables requiring no runtime Python or libc. The shell fixture separately assembles a fixed syscall adapter and verifies its bytes. | Select, pin, and test the complete carrier/compiler/packer source. A Python build driver is different from a Python runtime policy implementation; an assembly carrier must also be disclosed accurately. |
| [Public observation integration][observation] | A documented candidate connects HIA owners, a native syscall graph, actual installed process artifacts, localhost SSH, and a persistent audit owner. Durable acknowledgement and absolute deadlines survive pending continuations. | Reproduce equivalent integration evidence for the actual Pipecat service and its transport/provider set. Those Runtime observations do not establish Pipecat TLS, WebSocket, WebRTC, device I/O, or provider behavior. |

The Runtime [current source registration][runtime] explicitly keeps whole-runtime
replacement, production activation, and old-stack removal gates open. Its
historical component qualifications apply to their original exact source tuples.
They cannot be transferred to a newly composed Pipecat executable.

## Current compiler constraint

Pipecat's [compiler lock](../toolchain.lock.json) selects Hepta
`dafd797f12c3175241d5977166a243db51b2cea7`, Core v8. The pinned
[direct machine emitter][emitter] permits only `abort`, `calloc`, `malloc`,
`free`, `memset`, `memcpy`, and `memmove` as unresolved imports. The current
[build driver](../tools/build.py) composes closed HIA function bodies; it does not
make an arbitrary socket, clock, thread, or external-function import available.
Thus writing a state engine alone cannot perform an OS effect. Runtime's source
patterns need an explicitly integrated native carrier or a separately verified
compiler effect ABI; they are not a drop-in binary for this build profile.

Pipecat borrowed exports currently cap each admitted extent at 1 MiB. Runtime
owners use other capacity profiles, including larger work regions. Compiler
identity, calling convention, extent limits, ownership and continuation formats
must be reconciled before code or images can be shared.

## Concrete implementation sequence

1. Define a private effect request/result ABI with an operation, an owned channel
   identity, a generation, an absolute deadline, and retained input/output
   ranges. HIA decides admission, retry, cancellation and completion. An OS
   adapter executes only the admitted operation and reports actual results.
2. Connect queue and frame ownership to a single native pump. A pending write
   keeps its range and offset until a positive write advances it; `EINTR`,
   `EAGAIN`, partial writes, close and failure remain distinct. Do not release a
   payload merely because cancellation interest was removed. Keep absolute
   deadlines unchanged through retries and capacity growth.
3. Build a complete executable from pinned HIA owners and the explicit
   mechanical carrier. Record all source, ABI, compiler and output identities.
   The current ctypes loader remains a verification harness, not the service.
4. Execute real pipe/socket-pair integration cases for backpressure, partial
   writes, readiness, concurrent completion, interruption, EOF, cancellation,
   monotonic deadlines and descriptor retirement. Compare public frame order
   and ownership observations with the original Rust behavior. Then qualify
   each actual network/device/provider path under its own supported contract.

The local [effect slice](effect_runtime.md) now qualifies a standalone executable
for real pipe I/O, clocks, retries, cancellation and retirement. The lifecycle
[commit owner](lifecycle_commit.md) separately qualifies staged publication and
cleanup policy. The [native queue composition](composition_queue.md) now derives lifecycle
ACKs from actual HIA queue results. A separate [payload arena](payload_arena.md)
qualifies reference/lease retention. Their joint integration, task execution and
actual network/device/provider routes remain open. An OS-write result is not a lifecycle queue ACK.

[task]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/native/runtime_mcp_task_host_abi.md
[sdk]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/native/sdk_request_task_queue_baseline_abi.md
[send]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/scripts/runtime_mcp_task_send.S
[fence]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/native/effect_owner_fence.hepta
[io]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/scripts/hia_native_io_build.py
[process]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/scripts/hia_native_shell_process_build.py
[observation]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/docs/hia-native-public-observation.md
[runtime]: https://github.com/TrillionniumFoundation/hepta-runtime/blob/240778b335d580d9a816acd7b0037536a3f6600d/hia/native/README.md
[emitter]: https://github.com/TrillionniumFoundation/Hepta/blob/dafd797f12c3175241d5977166a243db51b2cea7/hepta/hia_program_native.py
