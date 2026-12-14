# Native read/write/readiness effect slice

[effect_owner.hia](../runtime/effect_owner.hia) drives a Linux byte-stream
executable through [effect_carrier.S](../runtime/effect_carrier.S). HIA owns the
pending payload generation, acknowledgement offset, retry decisions, absolute
deadline, cancellation admission, and logical retirement. The separate carrier
performs actual nonblocking reads, writes, polls, monotonic-clock observations,
control reads, and closes. Python builds and tests the artifacts; the running
executable has no Python callbacks, C/Rust runtime, dynamic interpreter, or
unresolved imports.

This qualifies an **executed single-channel OS effect slice**.
`NATIVE_EFFECT_RUNTIME`, whole-program HIA, and whole-project rewrite gates
remain open. Pipecat Frame queues, asynchronous tasks, provider clients, network
protocols, devices, and production routes are not connected to this pump. The
assembly carrier is an explicit implementation dependency. This qualification
does not establish equivalence to the complete original Tokio pipeline.

## Compiler and artifact boundary

The [compiler lock](../toolchain.lock.json) remains Hepta
`dafd797f12c3175241d5977166a243db51b2cea7`, Core v8. Its
[direct native emitter][emitter] permits only `abort`, `calloc`, `malloc`,
`free`, `memset`, `memcpy`, and `memmove` as unresolved imports.
`_inspect_object` checks that bound. The ordinary
[build driver](../tools/build.py) retains its direct-machine-code, no-assembler,
no-C/Rust/LLVM, and no-fallback gates.

The new owner object imports only `abort`. The carrier supplies it with
`exit_group(70)` and calls the two admitted owner exports using SysV AMD64.
No new compiler instruction or unrestricted external import was introduced.
The separate [carrier builder](../tools/build_effect_runtime.py) reports:

| Artifact | Generation path | Recorded claim |
|---|---|---|
| HIA owner object | Existing pinned direct HIA emitter | `owner_direct_hia_machine_code=true`, `owner_assembler_used=false` |
| Mechanical carrier object | GNU `as --64` over committed source | `carrier_assembly_used=true` |
| Complete executable | GNU `ld -static` over both objects | `whole_program_hia=false`, `complete_effect_runtime=false` |

The builder binds source, ABI, compiler lock, builders, carrier bytes, owner
receipt, object files, assembler/linker identities, and final executable hash.
An independent ELF-table reader requires x86-64 `ET_EXEC`, no undefined
symbols, no dynamic segment/interpreter, and no executable stack or writable
executable load segment. It checks the exact owner import/export set and repeats
the source/object/tool identity checks after linking. Build success remains
`NATIVE_LINKED_NOT_EXECUTED`; execution evidence is separate.

The design was informed by locally inspected `hepta-runtime` commit
`240778b335d580d9a816acd7b0037536a3f6600d`, as described in
[runtime_integration.md](runtime_integration.md). Its task-send carrier retains
offsets on `EAGAIN`, acknowledges positive writes, and observes monotonic
time. No Runtime source or binary is copied or linked here. That local revision
is background evidence, not a fetched dependency or transferred qualification.

## Private launch contract

A trusted launcher supplies live, exclusive channels:

| Descriptor | Meaning |
|---|---|
| 0 | Input byte stream |
| 1 | Output byte stream |
| 3 | Cancellation control; one received byte requests cancellation |
| 4 | Trusted best-effort diagnostic observer |

The carrier puts all four descriptors into nonblocking mode, ignores `SIGPIPE`
so output failure becomes `-EPIPE`, and installs a no-op `SIGUSR1` handler
without `SA_RESTART` for actual interruption tests. The one-second timeout is a
fixed private launch constant. Public input bytes, JSON, arguments, and
environment fields cannot select descriptors, operations, state addresses,
generations, or deadlines. Control EOF retires descriptor 3 and lets the data
stream continue.

The native process owns separate fixed storage for state, requests, results,
report, and a 65,536-byte retained payload. It keeps these addresses private.
Calling the owner library separately requires live exclusive buffers throughout
the pending operation, in addition to the synchronous borrowed-ABI requirements.

## Owner ABI

```text
pc_effect_owner_init(state: mutbuf, request: mutbuf,
                     timeout_ns: u64) -> u32
pc_effect_owner_step(state: mutbuf, result: readbuf,
                     request: mutbuf, report: mutbuf) -> u32
```

Required extents: state 256 bytes, request 64, result 64, report 160. The existing
foreign wrapper caps each supplied extent at 1 MiB. Only the required prefixes
are written.

Initialization admits a timeout of `1..60_000_000_000` nanoseconds and requests
the first clock observation. A state already bearing the owner's magic is
refused, including a completed state. Initialization cannot silently reset a live
pending generation. Native startup initializes once.

Each request is eight little-endian `u64` words:

```text
[operation, sequence, logical_channel, payload_offset, byte_length,
 readiness_interest, poll_timeout_ms, final_exit_code]
```

Each result is eight words:

```text
[operation, sequence, signed_syscall_result_bits, monotonic_ns,
 readiness_observation, 0, 0, 0]
```

| Operation | Mechanical action | Observed result |
|---|---|---|
| 1 | `clock_gettime(CLOCK_MONOTONIC)` | Actual status and converted nanoseconds |
| 2 | `read(0, payload, count)` | Actual signed byte count/error |
| 3 | `write(1, payload + offset, count)` | Actual signed byte count/error |
| 4 | `poll` over selected fixed channels | Actual result and readiness bits |
| 5 | Read one control byte from descriptor 3 | 1 cancellation, 0 control EOF, negative error |
| 6 | Close one logical channel | Actual signed close result |
| 7 | Attempt one diagnostic write to descriptor 4, then exit | Terminal; no further result accepted |

Logical channels 0, 1, 2 map to input, output, and cancellation. Logical channel 3
is used only by terminal reporting. Readiness bits are input 1, output 2, control
4, invalid descriptor 8. The carrier maps input/control
`POLLIN/POLLHUP/POLLERR`, output `POLLOUT/POLLHUP/POLLERR`, and `POLLNVAL`.
Hangup is followed by a real read/write rather than a fabricated EOF or transfer.

Exactly one effect is outstanding. Every request, including clocks, retries and
closes, gets a new sequence. HIA matches both operation and sequence before
processing the result. The retained generation stays private in owner state;
unique in-order sequences bind observations to that one current generation.
This is sequential ownership, not an asynchronous completion registry or proof
against arbitrary foreign code modifying private memory.

## Ownership, deadline and cancellation behavior

A positive input read admits one generation. HIA requests no further input read
while it has unacknowledged bytes. Only a positive output result advances the
offset, by exactly the returned count. Short writes retain the suffix.
`EAGAIN` and `EINTR` preserve generation, offset, and absolute deadline.
A zero-byte write for a nonempty range is an I/O failure.

After a positive read or short write, HIA permits one optimistic nonblocking
write. `EAGAIN` changes the next action to output/control readiness polling.
Requesting a write never acknowledges its requested length.

The first successful clock sets `absolute_deadline = now + timeout`.
Progress, readiness, interruption and retry do not reset it. After readiness,
HIA selects the next operation and asks for a fresh clock before dispatching it.
Reaching the deadline between readiness and the next operation therefore stops
that operation. The remaining poll budget is rounded upward to milliseconds;
the absolute deadline is checked again after poll. Actual clock values come from
the kernel. This is not a hard real-time scheduling guarantee.

When data and cancellation are simultaneously ready, HIA selects the control
read. A received byte stops payload work. A deadline already reached at the
following clock admission takes precedence. Control EOF and retryable control
errors remain distinct from a received cancellation.

A fully written generation is logically retired once, allowing the fixed buffer
to be reused for the next read. On data EOF, cancellation, deadline, or I/O error,
HIA requests each outstanding input/output/control close. An unfinished
generation retains its bytes and offset until all close results settle. Only
then is the unwritten suffix accounted as discarded and the active generation
cleared. This is logical ownership retirement of fixed storage, not a
mid-operation allocator free.

Linux close is never retried: an interrupted call may already have retired its
descriptor. HIA records the error and advances the retirement mask. This process
never adopts or reuses a new descriptor. A close error changes an EOF/running
path to I/O failure; a cancellation/deadline reason is preserved with the last
errno. Direct owner tests cover this rule without claiming to have physically
forced an interrupted Linux close.

| Final reason | Exit |
|---|---:|
| Input EOF, with all admitted bytes acknowledged | 0 |
| Cancellation byte received | 125 |
| Absolute deadline reached | 124 |
| I/O/clock/close failure | 74 |
| Carrier startup failure, private invariant failure, or compiler trap | 70 |

The last row has no successful HIA report/retirement guarantee. Process exit
releases descriptors through the OS. Explicit HIA retirement is qualified for the
ordinary completion, cancellation, deadline, and reported-error paths.

## Refusals and atomicity

The borrowed wrapper returns `u64`: high 32 bits ABI status, low 32 bits owner
status.

| Owner status | Meaning |
|---|---|
| 0 | Accepted observation and published next request |
| `0x80000001` | Invalid initialization, stale/wrong operation or sequence, impossible result, backwards/overflowing clock, or inconsistent admitted owner state |
| `0x80000002` | Required state/request/result/report extent too short |

ABI statuses retain their pinned meanings: 1 excessive extent, 2 null nonempty
range, 3 pointer-extent overflow, 4 mutable-range overlap. Refusals preserve state,
request and report bytes. Tests cover stale tags, oversized read/write results,
active-generation mismatch, unrequested readiness, backwards/overflowing clock,
reinitialization, capacity, aliasing, null, pointer overflow and excessive extent.
These checks do not establish arbitrary foreign-pointer allocation provenance.

## Terminal diagnostic report

The report contains twenty little-endian `u64` words:

| Words | Meaning |
|---|---|
| 0 | Magic bytes `PIEFXR01` |
| 1 | Reason: 1 EOF, 2 cancellation, 3 deadline, 4 I/O error |
| 2–4 | Bytes read, positively acknowledged bytes written, discarded suffix |
| 5–7 | Input read calls, output write calls, partial writes |
| 8–10 | `EAGAIN` observations, poll calls, clock calls |
| 11–13 | Admitted generations, retired generations, retired-channel mask |
| 14–15 | First and latest successfully observed monotonic nanoseconds |
| 16–19 | Last errno, final sequence, cancellations, retried `EINTR` count |

Terminal invariants are `read = written + discarded`,
`generations = retired_generations`, and channel mask 7. Successful data EOF
discards no admitted bytes. Unread upstream bytes are not counted as retained
payload or discarded suffix.

Descriptor 4 must be live at launch, but delivery of the report is optional:
the single terminal write is nonblocking and best-effort. A full/broken observer
cannot hold settled payload ownership or change acknowledgements. This is not a
persistent audit owner, durable log, or reliable control protocol.

## Reproduce and qualify

```sh
python3 -I -B hia/tools/build_effect_runtime.py \
  --hepta /path/to/pinned/Hepta \
  --output /tmp/pipecat-effect-build

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
PIPECAT_EFFECT_REPORT=/tmp/pipecat-effect-execution.json \
python3 -B hia/tests/test_effect_runtime_native.py
```

The ordinary `hia/tools/verify.py` automatically discovers the owner and its
18 tests. Its source-bound `PIPECAT_HIA_BUILD_DIR` already contains both owner
object and shared library; the tests reuse it. The separate builder also accepts
`--native-output /path/to/ordinary/native-build`. No Rust oracle is needed.

CI needs GNU `as` alongside the existing GNU `ld`, Linux nonblocking pipes,
signals, `posix_spawn`, pipe capacity controls, and read access to its own
child's `/proc/<pid>/syscall` and `/proc/<pid>/status`. Missing tools or denied observations fail
qualification; there is no optional skip. Test-only procfs observation waits for
a sleeping child in actual `poll`. The signal control records its voluntary
context-switch count before SIGUSR1 and requires a higher count in a newly
blocked poll before sending cancellation. This makes signal handling and retry
observable even when the child is delayed by host scheduling. Input priming
requires an 8,192-byte pipe; output is reduced to 4,096 bytes.

Nine mandatory cases execute the standalone ELF:

| Executed case | Required observation |
|---|---|
| 8,192-byte input, 4,096-byte output pipe | Actual short write and `EAGAIN`, then exact bytes and EOF |
| Cancellation with full output | Exit 125; 4,096 acknowledged and 4,096 discarded after retirement |
| Blocked output deadline | Exit 124; actual clock observations span at least one second |
| `SIGUSR1` during poll | Actual `EINTR` retry before subsequent cancellation |
| Control EOF | Data continues; cancellation count stays zero |
| Output pipe without reader | Actual `EPIPE`; pending input survives until close settlements |
| Input and cancellation already ready | Cancellation wins before input admission |
| Full diagnostic pipe | Normal payload EOF exits without waiting for the report |
| 262,144-byte input stream | Exact ordering across multiple generations, all retired once |

Other native owner tests cover stale-result atomicity, partial acknowledgements,
generation matching, cancellation fences, close errors, retry rules, deadline
admission after readiness, and foreign-buffer guards. Controlled owner results
are separate from claims about physically reproduced kernel conditions. Build
receipts stay build-only. The execution report binds actual cases to the
executable hash; unittest and whole-tree qualification determine pass or fail.

## Next integration boundary

The next step must bind this effect protocol to Pipecat queue/frame ownership,
task cancellation and shutdown. It needs retained frame storage, actual queue
admission/order, concurrent generations, completion/waiter lifetime, and owned
failure paths. A positive OS write is not a queue-publication acknowledgement;
the lifecycle owner must retain its shared admission lock across a real queue
try-send and its matching acknowledgement. Supervisor/output-close facts must
represent completed effects.

Multiple channels, descriptor registration/reuse, sockets, TLS, WebSocket,
WebRTC, audio devices and providers each need concrete native integration and
execution controls. Replacing the explicit assembly carrier with a verified HIA
effect/code-emission capability remains a separate whole-program HIA requirement.
This slice preserves the compiler lock and does not relabel assembly to close
that gate.

[emitter]: https://github.com/TrillionniumFoundation/Hepta/blob/dafd797f12c3175241d5977166a243db51b2cea7/hepta/hia_program_native.py

