# Native static G.711 audio filters

Four complete Linux x86-64 executables now run PCM16LE / G.711 conversion:
`pcm-to-ulaw`, `ulaw-to-pcm`, `pcm-to-alaw`, and `alaw-to-pcm`.
The selected HIA compiler parses the composed HIA assembly, validates it, emits
the audio code, and writes the ELF header and fixed stdin/stdout entry.
The delivered executables require the Linux kernel; they have no interpreter,
dynamic loader, libc, Python runtime, Rust code, or separately assembled carrier.

This is the compiler's finite `selfhost_exec` filter profile. It collects the
entire bounded stdin stream before calling the HIA audio function. It does not
replace the queued asynchronous worker, establish incremental audio latency, or
supply general socket, TLS, device, readiness, cancellation or deadline effects.

## Build and run

Use a complete checkout of the exact commit in `hia/toolchain.lock.json`,
including the upstream qualification tools and source closure:

```sh
git clone https://github.com/TrillionniumFoundation/Hepta.git /tmp/pipecat-hepta
git -C /tmp/pipecat-hepta checkout dafd797f12c3175241d5977166a243db51b2cea7
python3 -B hia/tools/build_audio_filters.py \
  --hepta /tmp/pipecat-hepta --output /tmp/pipecat-audio-filters
python3 -B hia/tools/qualify_audio_filters.py \
  --hepta /tmp/pipecat-hepta --build /tmp/pipecat-audio-filters \
  --output /tmp/pipecat-audio-filter-tests
/tmp/pipecat-audio-filters/pcm-to-ulaw < input.pcm > output.ulaw
/tmp/pipecat-audio-filters/ulaw-to-pcm < output.ulaw > decoded.pcm
```

Each output directory must be new. PCM bytes are signed 16-bit little endian;
there is no WAV header. Codec conversion does not choose a sample rate.
The processes accept no command-line arguments.

The build first verifies the existing direct-compiler lock, the exact upstream
Git commit, its support-contract Git object, and every file in the cold source
closure. It then runs the complete upstream cold replay with its unchanged
180-second qualification limit. The original B1/B2/B3 chain must be identical;
the modified-compiler chain must change code and then reach its own fixed point.
A B0-only build, partial suite, late result or incomplete cleanup is rejected.

For an already completed local replay, `--cold-report PATH` reuses its full
source export, nested qualification and B3 compiler image. Their hashes,
source inventory, complete checks and process-ownership result are rechecked.
This is custody checking on the trusted build host, not authentication against
a caller who can replace the tool and all local evidence.

Python remains the build, test and process-ownership driver. The explicit B0
bootstrap and upstream independent witnesses retain their documented Python,
GNU linker, libc and C-toolchain trust boundaries. The output audio programs
are emitted by the native HIA successor. No whole-language or whole-project
self-hosting conclusion follows from this bounded delivery.

## Source and ABI

`audio/filters.hia` composes the existing `audio/audio` implementation.
Its four entries accept input, output and workspace borrowed ranges, return a
byte count, and translate the original PCM-frame and capacity errors into the
fixed executable profile's result values. The workspace is reserved by the
profile and remains unchanged by these audio entries.

The separately callable shared-library ABI keeps its ordinary high-32-bit
extent/null/address-wrap/overlap status. The low 32 bits contain the output
count, `0xffffffff` for an incomplete PCM sample, or `0xfffffffe` for short
output capacity. The caller still supplies live, disjoint mutable allocations.
The executable obtains its three fixed, non-overlapping 1 MiB ranges through
the profile's Linux mmap entry; these are internal allocations, separate from
the shared library's foreign-buffer admission.

All four composed programs contain 21 functions and 334 HIA operations.
The source-composition driver reorders the selected entry and emits the
canonical grammar without blank function separators. Representation lowering,
semantic validation, machine instructions and ELF layout are produced by the
qualified successor compiler.

## Bounds and process outcomes

| Outcome | Result |
| --- | --- |
| Valid input, including empty input | Exit 0; exact converted bytes on stdout |
| Odd byte length supplied to a PCM encoder | Exit 2; no output |
| More than 1 MiB input | Exit 3; no output |
| Decoder input greater than 512 KiB | Exit 3; required PCM would exceed 1 MiB |
| Read/write failure or initial mmap failure | Exit 4 when the syscall returns an error |
| Any extra command-line argument | Exit 64; no output |
| Closed output pipe with default SIGPIPE disposition | Process terminates with SIGPIPE |
| Closed output pipe with inherited ignored SIGPIPE | Exit 4 after EPIPE |

An encoder can consume exactly 1 MiB and produce 512 KiB. A decoder can consume
exactly 512 KiB and produce 1 MiB. The entry retries interrupted read/write
syscalls, but this application qualification does not claim injected EINTR or
observed child short-write syscalls. The existing queued-worker qualification
retains its separate actual short-write/EAGAIN/EINTR observations.

## Executed evidence

The [complete application receipt](../tests/data/audio_filters_qualification_ai395.json)
records **74 actual static-ELF cases** and their input/output hashes.
The [build receipt](../tests/data/audio_filters_build_ai395.json) binds each
program to source, ABI, compiler and native-emission receipts.

- Complete independent CPython 3.12.14 `audioop` codebooks: every 65,536 signed
  PCM16 encoder input per codec and every 256 decoder codeword per codec.
- Random buffers, empty input, exact maximum sizes, odd PCM and decoder capacity
  failures, overflowing stdin, and unexpected arguments.
- Closed stdin, full stdout and mmap failure in separately owned processes.
- Real 4 KiB pipes with fragmented parent writes, 257-byte reads and backpressure;
  all four programs' complete outputs match the independent tables.
- Both inherited SIGPIPE dispositions, with explicit expected process outcomes.
- Six normal native-library tests also cover three-buffer ABI guards, output
  tails, unaligned canaries, zero extents and rejection atomicity.

The recorded cold replay passed all **11 cold checks** and all **5,049 nested
qualification checks**, taking **72.396 seconds** within the original budget.
B1, B2 and B3 share SHA256
`9f5b9d548974b60156912bc56a9660a62a87b8021f8be3db305ad99d0c0e9c3e`.
Every delivered ELF is 21,059 bytes, has one RX load segment and a non-executable
RW stack declaration, and has no PT_INTERP. Exact per-program hashes are in the
receipt. These are observations on the recorded Linux x86-64 host.

The GitHub native-contract workflow runs the full module suite, a fresh cold
compiler qualification, and the 74 executable cases, retaining their reports.
A workflow definition alone does not establish a successful CI run.


## Independent GitHub cold replay at `ff28d36`

GitHub Actions [run 49459928596](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49459928596),
static-audio job `152254182596`, checked out application commit
`ff28d362654c5bb931ec24792aa8210b537ce4d9` and pinned compiler commit
`dafd797f12c3175241d5977166a243db51b2cea7`. The actual job completed
`COLD_SELFHOST_REPLAY_PASS`: all 11 cold-isolation checks and 5,049 nested
compiler checks passed. All four produced static executables passed the
unchanged 74-case audio qualification. The cold replay took 94.384 seconds
within its unchanged 180-second budget.

The downloaded artifact `16843000056` was checked locally against its GitHub
ZIP digest `89ed30aa2d386a28ecd96b85d647ee686f8b65f413d220933fe2e11c48336b3c`.
The build receipt, cold receipt, nested report, four generated sources and four
ELF hashes agree across the artifact. The two input HIA/ABI pairs match the
exact application commit. The build receipt SHA-256 is
`fa276236e4735e98627fae6d1f8916a44c31ed8a80b76137cd5ec8a4f1f67bce`;
the 74-case qualification receipt SHA-256 is
`8efd7d6bb57f729bf750893478a59ad7cbfe70d0353208ecc91912bbd1a0edac`.

This is executed evidence for the existing four bounded static filters. They
collect complete input before transformation; the result does not qualify an
incremental audio deadline, the asynchronous queued worker, the other native
modules' selfhost interfaces, or whole-project replacement.
