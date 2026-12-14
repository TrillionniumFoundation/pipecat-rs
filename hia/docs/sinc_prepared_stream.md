# Prepared native sinc streaming

`audio/sinc_prepared_stream.hia` adds an explicit native preparation step for
periodic sinc weights. The resulting immutable bank can serve successive
`process` and `flush` calls and independent streams with the same configuration.
The existing `audio/sinc_cached_stream` API still rebuilds its bank inside each
applicable call; its source and behavior are unchanged by this module.

The audio mathematics, byte decoder, ring state, sample ordering, size queries,
flush recovery and reset semantics come from the frozen native sinc modules.
Python supplies test transport, building and measurements. It does not generate
production coefficients or PCM.

The latest source-bound regression and paired timing qualification is in the
[accumulator loop rewrite](#exact-accumulator-loop-control-rewrite) below.
Earlier performance sections preserve the observations for their historical
implementations.

## Ownership and numerical provenance

A valid prepared bank has two separate properties:

1. Its descriptor and extent describe a supported configuration and table layout.
2. Its coefficient body was produced by a successful native
   `pc_sinc_prepared_bank_init` or `pc_sinc_prepared_init` from the compatible
   implementation, and those bytes have remained unchanged.

Each runtime operation checks the first property. The second is a caller
lifetime precondition, just as a live streaming state must retain its native
initialization and ownership history. The caller owns the allocation, keeps it
alive for every use, and treats the complete used bank range as immutable after
successful preparation. No production host code may substitute generated
weights. Do not mutate or reinitialize a bank while any stream borrows it.

The native preparation call computes all weights. Later calls borrow the bank
as `readbuf`; there is no coefficient recomputation or body checksum in the
streaming path. The format magic and version identify a layout. They are not
authentication, an unforgeable provenance token, or proof that an arbitrary
coefficient body is correct. In particular,
`pc_sinc_prepared_check_descriptor` checks only descriptor, configuration and
range. Its test deliberately changes a coefficient byte and confirms that the
descriptor checker still succeeds, without rendering from that invalid owner.

This API does not authenticate against a malicious caller with same-process
memory access. Shape validation cannot establish numerical origin, and this
module makes no such claim. Changing the compiler/module implementation requires
fresh native preparation unless compatibility of the coefficient format and
numeric implementation has separately been established. Prepared banks are
runtime owners, not a portable serialized cache accepted from untrusted input.

The streaming state does not retain a raw bank pointer. Each call supplies the
bank explicitly and native code checks its rates and channel configuration
against the state. Multiple streams may read one bank while holding distinct
mutable states, outputs and work allocations. A different valid, immutable,
natively prepared bank for the same configuration may be supplied on a later
call. No descriptor check alone turns arbitrary bytes into such a valid owner.

## Public API

All functions use the standard bounded native ABI. Each `readbuf` or
`mutbuf` expands to a live pointer and byte length. The maximum extent of each
borrowed range is 1 MiB. Borrowed exports return a 64-bit value with an owner
guard status in the high 32 bits and the Core status or byte count in the low
32 bits.

| Function | Arguments | Successful result |
| --- | --- | --- |
| `pc_sinc_prepared_bank_bytes` | input rate `u32`, output rate `u32`, channels `u16` | Required bank bytes |
| `pc_sinc_prepared_bank_init` | bank `mutbuf`, rates, channels | 0; native bank initialized |
| `pc_sinc_prepared_init` | state `mutbuf`, bank `mutbuf`, rates, channels | 0; both owners initialized |
| `pc_sinc_prepared_attach` | state `mutbuf`, bank `readbuf` | 0; state initialized to bank configuration |
| `pc_sinc_prepared_check_descriptor` | bank `readbuf`, expected rates, channels | 0; descriptor and expected configuration match |
| `pc_sinc_prepared_reset` | state `mutbuf`, bank `readbuf` | 0; original state reset semantics |
| `pc_sinc_prepared_process` | state `mutbuf`, input `readbuf`, output `mutbuf`, work `mutbuf`, bank `readbuf` | Output bytes produced |
| `pc_sinc_prepared_flush` | state `mutbuf`, output `mutbuf`, work `mutbuf`, bank `readbuf` | Output bytes produced |

Use the original `pc_sinc_state_bytes`, `pc_sinc_process_required`,
`pc_sinc_flush_required` and `pc_sinc_snapshot` for state allocation,
preflight and observation. The state layout is identical to `audio/sinc` and
`audio/sinc_cached_stream`. Work requires `channels * 8` bytes whenever the
original API requires arithmetic work; identity and zero-output behavior follow
the original API.

A typical lifecycle is:

1. Query state and bank sizes for a valid configuration and allocate disjoint
   mutable owners.
2. Call combined `pc_sinc_prepared_init`, or prepare a bank and call
   `pc_sinc_prepared_attach` for each new state.
3. Keep the bank immutable; query output size and call prepared `process` for
   each incoming byte chunk.
4. Call prepared `flush` after complete input frames, or prepared `reset`
   to discard the current stream under the original reset semantics.
5. Reuse the bank for the next stream or attach another state of that same
   configuration. Release it only after all borrowers are finished.

The combined initializer preflights both allocations before writing either.
Attaching is an initializer: it initializes a state for the bank's configuration
and may discard an existing stream. Runtime `reset`, `process` and `flush`
instead require a valid state whose configuration already matches the bank.

## Descriptor and bounded table

The first 96 bytes contain twelve little-endian unsigned 64-bit words.

| Byte offset | Field |
| --- | --- |
| 0 | Magic `0x314b4e4250534350` (`PCSPBNK1` in byte order) |
| 8 | Format version, 1 |
| 16 | Input rate; must fit `u32` |
| 24 | Output rate; must fit `u32` |
| 32 | Channels; must fit `u16` and the supported channel profile |
| 40 | Native cutoff binary64 bits |
| 48 | Native radius |
| 56 | Greatest common divisor of input and output rates |
| 64 | Number of phases, output rate divided by that divisor |
| 72 | Coefficient table bytes |
| 80 | Total used bank bytes including descriptor |
| 88 | Mode: 0 identity, 1 cached, 2 direct fallback |

The descriptor checker recomputes the native configuration, cutoff, radius,
divisor, phase count, table size and mode, compares every descriptor field,
and verifies the bank contains the complete required extent. It does not scan
the coefficient body. Passing a longer bank allocation is allowed; native init
and all runtime calls preserve the unused suffix.

For radius `r` and `P = output_rate / gcd(input_rate, output_rate)`, the
candidate table size is `P * (2*r + 2) * 8`. Each row holds `2*r + 1`
ordered weights, using the frozen skip sentinel for excluded offsets, followed
by the ordered weight sum. The body starts at byte 96. Phase rows are indexed
by `remainder / gcd(input_rate, output_rate)`.

Identity conversions use a 96-byte descriptor with no table. A nonidentity
candidate table larger than 1 MiB minus 96 bytes also uses a 96-byte descriptor,
mode 2, and delegates runtime work to the frozen direct native path. This is a
configuration-derived fallback, recorded in the bank descriptor. An allocation
shorter than the queried bank size returns `SMALL`; it does not silently choose
a different mode. In mode 2, runtime calls still validate the descriptor and
configuration and never modify the bank.

## Error order and failure atomicity

The original bounded configuration profile is unchanged: nonzero rates,
1–64 channels, output/input ratio between 1/64 and 64, and the original bounded
total-frame profile. Error precedence follows the original configuration
validator.

| Core status | Meaning |
| --- | --- |
| `0x80000001` | Incomplete input frame at flush |
| `0x80000002` | Insufficient state, bank, output or work capacity |
| `0x80000003` | Invalid rate |
| `0x80000004` | Invalid channel configuration |
| `0x80000005` | Ratio outside the supported profile |
| `0x80000006` | Total-frame or bounded result profile exceeded |
| `0x80000007` | Invalid streaming state |
| `0x80000008` | Malformed or truncated bank descriptor/layout |
| `0x80000009` | Valid bank configuration differs from the expected configuration |

Borrowed owner guards reject oversized extents, null nonempty ranges, wrapping
address ranges and forbidden aliases before entering Core code. Every range
participating in a mutable borrow must be disjoint from the other live ranges.
Read-only input and bank ranges may overlap because both are immutable during
the call.

For runtime calls, state validation precedes bank descriptor validation, and
matching configuration precedes original required-size and capacity checks.
Only then can state, output or work be written. All returned errors leave
every mutable allocation unchanged. The bank is unchanged on both success and
failure. A short output or work range therefore allows a retry with the same
state and bank. An incomplete-frame flush preserves pending bytes so more
input can complete the frame before retry. Successful output writes are
limited to the returned prefix, and work/state suffix guards remain untouched.

## Numerical and lifecycle equivalence

Native preparation calls the same frozen weight function and performs the same
offset traversal and ordered weight summation as the rebuilding cache. The
coefficient-table tests compare the complete body against a bank constructed
inside the existing native streaming path.

For rates `I` and `O`, let `g = gcd(I,O)`, `P = O/g`, and `A = I/g`.
Writing output index `k = qP + p` gives `kI = qAO + pI`. The center shifts
by `qA`, while the remainder is `pI mod O`. The native row for a remainder
therefore has exactly the same fraction, distance, skipped offsets, weights
and ordered weight sum as the direct calculation. Rates and remainders fit
`u32`, so their conversion to binary64 is exact.

Per channel, the prepared kernel preserves the original offset order, frozen
bit-exact `pc_f64_mul_i16` products and `pc_f64_add_fast` accumulation, preserving the complete `pc_f64_add` contract. Negative
indices read the original first frame; nonnegative indices use the original
clamping and absolute ring slot rule. The hoisted scalar accumulator writes
the same final work bits. State retirement, pending-byte decoding, frame
counters and final PCM rounding are unchanged.

This establishes cache reuse equivalence to the frozen HIA path under valid
owners. It does not enlarge the original finite qualification of native
transcendental approximations against Rust/libm into a universal numerical
proof. The live original Rust comparisons retain the existing <=1 LSB
acceptance criterion and report the actual maximum observed error.

## Validation

The native test suite exercises the original 124 lifecycle scenarios and
609 recorded operations, replays them through a freshly built original Rust
oracle when `PIPECAT_SINC_PREPARED_ORACLE` is supplied, and compares complete
state, work and PCM against the frozen direct HIA path. Additional cases cover
arbitrary byte fragmentation, identity and oversized-period fallback,
backpressure, recoverable flush failures, reset, large counters and ring
retirement, unaligned buffers, all borrowed owner guards, native descriptor and
coefficient generation, malformed fields and truncated extents, configuration
mismatch, joint initialization atomicity, immutable bank sharing and switching
among prepared, rebuilding and direct execution on the same state.

The provenance negative control is intentional: a modified coefficient body
with an unchanged descriptor passes the descriptor-only checker. It is never
used for rendering, and the documentation does not describe that check as
coefficient integrity validation.

The completed live gate passed **14/14 tests with zero skips in 58.135 seconds**.
All 124 original scenarios and 609 operations were regenerated through the
fresh original Rust oracle. The compared 23,349 PCM samples had a maximum
observed difference of **0 LSB**. The extended matrix performed **3,451 exact
direct-HIA operation comparisons**, including complete state and work bytes.
The coefficient-origin, descriptor-only negative control and read/read overlap
tests also passed.

The native build receipt asserts direct machine-code emission and no fallback,
C, Rust, LLVM or assembler code-generation path. The original Rust oracle is a
test-only artifact compiled by the existing source-bound builder with Rust
1.98.0; it is not a production dependency.

To reproduce, build this module and the two comparison modules into a fresh
native output tree using the compiler locked by `hia/toolchain.lock.json`.
Set `PIPECAT_HIA_BUILD_DIR` to that tree and
`PIPECAT_SINC_PREPARED_ORACLE` to a freshly built
`hia/tests/build_sinc_oracle.py` artifact, then run:

```text
python3 -B -m unittest discover -s hia/tests -p test_sinc_prepared_stream_native.py -v
```

Without the optional live-oracle environment variable, the mandatory recorded
original controls and source receipts still run, but a new live Rust replay is
not claimed. The completed qualification above supplied that variable.

## Performance measurement

`hia/tests/benchmark_sinc_prepared_stream.py` measures the same eight
small-chunk configurations as the rebuilding-cache benchmark: 8 kHz input to
16 kHz or 48 kHz mono at 5, 10 and 20 ms; 44.1 kHz to 48 kHz stereo at 10 ms;
and 48 kHz to 8 kHz stereo at 10 ms.

Every repetition times native bank initialization and native state attachment
separately. The subsequent stream contains 20 process calls and one flush.
Three repetitions retain 60 individual process timings and three flush
timings per configuration, with direct/prepared execution order alternating
inside each pair. Bank allocation, input/output allocation, required-size
queries and verification are outside the timed native call. State validation,
descriptor/configuration validation and borrowed owner checks remain inside
every prepared-call measurement. The complete PCM, state and work bytes must
match after every pair, and the entire bank must remain unchanged.

The JSON records initialization distributions, individual wall and process
CPU timings, median/p95/maximum process time, separate flush times and counts
of process calls exceeding the input chunk duration. Preparation is not
amortized into a headline steady-state figure. These are unpaced service-time
observations on the recorded host, not a scheduling, device-I/O or all-platform
real-time guarantee. Any remaining deadline gap is reported as an open
performance limit.

### Recorded ai395 observations

The recorded run took place on 2026-12-14, from 12:54:48 to 12:57:23 UTC,
on AMD RYZEN AI MAX+ 395, 32 logical CPUs, Linux 7.0.0-38-generic, glibc 2.43,
and Python 3.14.4. The full observations are in
`hia/tests/data/sinc_prepared_stream_benchmark_ai395.json`.
All **504 paired operations** matched complete PCM, state and work bytes;
every prepared bank remained unchanged. Each row below includes 60 process
calls, with all startup calls retained.

| Rates (Hz) | Channels | Input chunk (ms) | Process p50 (ms) | p95 (ms) | Maximum (ms) | Calls above chunk duration |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 8000 → 16000 | 1 | 5 | 1.350 | 1.374 | 1.436 | 0/60 |
| 8000 → 16000 | 1 | 10 | 2.707 | 2.956 | 3.009 | 0/60 |
| 8000 → 16000 | 1 | 20 | 5.582 | 5.956 | 8.942 | 0/60 |
| 8000 → 48000 | 1 | 5 | 3.996 | 4.074 | 4.097 | 0/60 |
| 8000 → 48000 | 1 | 10 | 8.082 | 8.202 | 9.237 | 0/60 |
| 8000 → 48000 | 1 | 20 | 15.943 | 16.305 | 16.470 | 0/60 |
| 44100 → 48000 | 2 | 10 | 16.655 | 16.929 | 17.157 | 60/60 |
| 48000 → 8000 | 2 | 10 | 15.024 | 15.445 | 15.460 | 57/60 |

Native preparation and attachment are timed separately, three observations of
each per row. Bank initialization generates the full table. Attachment checks
the descriptor and initializes a fresh stream state.

| Rates (Hz) | Channels | Input chunk (ms) | Bank bytes | Bank-init p50 (ms) | State-attach p50 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 8000 → 16000 | 1 | 5 | 1248 | 1.428 | 10.281 |
| 8000 → 16000 | 1 | 10 | 1248 | 1.433 | 11.261 |
| 8000 → 16000 | 1 | 20 | 1248 | 1.474 | 12.362 |
| 8000 → 48000 | 1 | 5 | 3552 | 4.390 | 11.691 |
| 8000 → 48000 | 1 | 10 | 3552 | 4.446 | 11.883 |
| 8000 → 48000 | 1 | 20 | 3552 | 4.389 | 13.511 |
| 44100 → 48000 | 2 | 10 | 92256 | 119.875 | 15.901 |
| 48000 → 8000 | 2 | 10 | 3392 | 4.300 | 18.221 |

In this run, all measured mono 8 kHz → 16 kHz and 8 kHz → 48 kHz process calls
fit their 5, 10 or 20 ms input duration. The corresponding historical rebuilding
cache record had exceeded the input duration for 59/60, 57/60 and 57/60 mono
8 kHz → 48 kHz calls at 5, 10 and 20 ms. Those historical observations are a
separate run, not simultaneous prepared/rebuild pairs.

The remaining stereo gaps are explicit: 44.1 kHz → 48 kHz takes a median
16.655 ms per 10 ms input chunk, and 48 kHz → 8 kHz takes 15.024 ms.
Respectively 60/60 and 57/60 process calls exceed 10 ms. Moving the 119.875 ms
median 44.1 kHz → 48 kHz bank construction out of every call removes the repeated
preparation cost, but the remaining sample arithmetic still misses that
observed per-call duration. These results do not close the stereo real-time
performance limit.

The direct/prepared pairs in this run provide per-call median speedups from
24.16x to 46.16x against the frozen uncached native path. They do not replace
the individual deadline and initialization measurements. Flush latency remains
reported separately in the JSON, and the nine-decimal JSON timing
serialization retains nanosecond units.

Reproduction command for the same matrix:

```text
python3 -B hia/tests/benchmark_sinc_prepared_stream.py --build NATIVE_TREE --output OBSERVATIONS.json
```

Original prepared-bank qualification artifact identities, before exact-add wiring:

| Artifact | SHA-256 |
| --- | --- |
| Prepared HIA source | `fa4183c9b9b26076b6a6f352fc0a4e95ceb498cdd26192f8e1eb857ffdda85dc` |
| Prepared ABI | `45ee1ea8126e4851bb1e9c83e05d8db52133fa53ddd9dd51f02b73b206f0ccba` |
| Assembled source with dependencies | `21c66e687f1c64254fa1b41c642760ce5fc15d615860d8f7ece5d2fb05784801` |
| Native shared library | `a7e165b94711e104eb342c74ec9dbe7fb24a3f340eefe4e1c773ed05eb8534c3` |
| Fresh original Rust oracle | `e0af1ec2fd28b49bd5891e46e2acdfe60134a0f0801bfd817bf2f975fec7a48a` |
| Recorded benchmark JSON | `ca385a50aef437c549ef71c3a4a996125950cd54f515b9c893d8068b6ecda5b9` |

The existing rebuilding API and its benchmarks remain available for callers
that cannot provide the explicit native-initialized immutable-bank lifetime
precondition.

The [retained live qualification receipt](../tests/data/sinc_prepared_stream_qualification_ai395.json)
contains the complete native build and original-Rust identities, test output,
source readback hashes and all comparison counts for the 14-test gate.

## Exact-add integration

The kernel now calls `numeric/float64_accum.pc_f64_add_fast` at its inner
sample-accumulation site. This is the only changed production call site.
The weight builder retains `pc_f64_add`; coefficients, bank format/version,
public API, state layout, traversal, product rounding, PCM rounding and error
order remain unchanged. The helper's complete binary64 contract and
3,358,012-pair qualification are documented in `hia/docs/float64_accum.md`.

The original prepared artifact is preserved with all 15 source/ABI/lock inputs.
`hia/tests/sinc_prepared_baseline.py` checks and captures those inputs against
its original native receipt, then loads the old artifact with an isolated
source-bound loader. Baseline source, ABI and assembled-source identities are
pinned, so the previous implementation cannot silently become the new one.

The integrated gate passed **14/14 tests, zero skips, in 61.388 seconds**,
with another freshly compiled original Rust resampler. All 124 original
scenarios and 609 operations passed, including 23,349 PCM samples with
**0 LSB** maximum observed error. The extended matrix made **3,451 exact
comparisons against direct HIA** and **3,451 exact comparisons against the
previous prepared artifact**, covering complete state, work, snapshots and
PCM. Unchanged native coefficient construction and complete table-byte
comparisons establish version-1 bank compatibility for this integration.

Set `PIPECAT_SINC_PREPARED_BASELINE_BUILD` to the previous build tree to add
old-prepared comparisons to the suite. Its default snapshot is
`BUILD/source_snapshot`; `PIPECAT_SINC_PREPARED_BASELINE_SNAPSHOT` overrides
that location. Original live Rust replay uses `PIPECAT_SINC_PREPARED_ORACLE`.
Without the baseline variable, mandatory recorded original and direct-HIA
controls still run, but no additional previous-artifact replay is claimed.

`hia/tests/benchmark_sinc_prepared_fastadd.py` pairs old/new prepared calls
inside one process with alternating order, using the same eight configurations.
Both versions natively initialize independent, byte-identical banks.
Preparation and state attachment are timed separately. All native owner,
state, descriptor, configuration and capacity checks remain inside measured
process/flush calls. Allocation, queries and verification are excluded.
Every pair compares complete PCM, state and work and checks bank immutability.

```text
python3 -B hia/tests/benchmark_sinc_prepared_fastadd.py --build CURRENT_NATIVE_TREE --baseline-build PREVIOUS_NATIVE_TREE --output OBSERVATIONS.json
```

### Paired full-stream observations

Recorded on ai395 before the subsequent full-repository regression:
2026-12-14T13:24:48.724384+00:00 to 2026-12-14T13:24:56.863784+00:00. The host was AMD RYZEN AI MAX+ 395,
32 logical CPUs, Linux 7.0.0-38, glibc 2.43, Python 3.14.4.
All **504 paired process/flush operations** matched complete PCM, state and
work, and all banks remained byte-identical and immutable. Each row contains
60 process calls including startup; preparation is excluded and separately
reported in the JSON.

| Rates (Hz) | ch | Chunk ms | Previous p50 ms | Fast-add p50 ms | Fast p95 ms | Fast max ms | Fast calls above duration |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8000 → 16000 | 1 | 5 | 1.351 | 1.045 | 1.128 | 1.355 | 0/60 |
| 8000 → 16000 | 1 | 10 | 2.730 | 2.106 | 2.125 | 2.286 | 0/60 |
| 8000 → 16000 | 1 | 20 | 5.451 | 4.199 | 4.241 | 4.251 | 0/60 |
| 8000 → 48000 | 1 | 5 | 3.955 | 3.042 | 3.068 | 3.076 | 0/60 |
| 8000 → 48000 | 1 | 10 | 7.909 | 6.072 | 6.103 | 6.798 | 0/60 |
| 8000 → 48000 | 1 | 20 | 15.854 | 12.165 | 12.187 | 12.207 | 0/60 |
| 44100 → 48000 | 2 | 10 | 16.430 | 12.754 | 12.834 | 12.866 | 60/60 |
| 48000 → 8000 | 2 | 10 | 14.623 | 10.923 | 11.011 | 11.279 | 57/60 |

This is an observed 1.288x–1.339x median improvement for complete native
streaming calls, distinct from the scalar helper measurements. Both stereo
10 ms configurations still exceed their input duration: 44.1 kHz → 48 kHz
takes 12.754 ms median, and 48 kHz → 8 kHz takes 10.923 ms.
The remaining gaps are not claimed closed. All six mono rows remain below
their measured chunk duration. These are service-time observations on this
host, not an all-platform or device/scheduler real-time guarantee.

Full observations, including both versions' individual wall/CPU times,
separate init/attach distributions, flush timings and output hashes:
`hia/tests/data/sinc_prepared_fastadd_benchmark_ai395.json`.

| Integrated artifact | SHA-256 |
| --- | --- |
| HIA source | `2c6f6f112479e35e2d344c3f475df4aaa693d085dd98837581dc99baf6c7fcfe` |
| ABI | `8ef9701d115ee7e4a4c3a4e1cbd5b311e5ec0b73352089ced3ad7e8c97edbb3d` |
| Assembled source | `9acff62c36f732f224e37206ea1e54da3858e6e6e678f7723f9e9a66fcd3d535` |
| Native library | `defa5e695ad232053fdb88aa9a86cf335142b26a45c114a82542e8caac17e06d` |
| Fresh original Rust oracle | `26345d76ae04e36e288bce8824bf8a0e91d03a4c459c3dcfed912daf60c8a47e` |
| Paired benchmark JSON | `44b7411dbac2b9fb98980b7351755c7df2e02dd1875d4f9957b0e4bbe72f0dd0` |

The integrated native closure has 113 functions,
within the existing 128-function gate. Future timing runs acquire the shared
ai395 `native-timing.lock` so repository-wide regression cannot overlap them.


## Exact compact PCM16 multiplication integration

The next integration changes one call in the prepared accumulator:
`pc_f64_mul_i16` becomes `pc_f64_mul_i16_fast`. The existing exact
`pc_f64_add_fast` call is retained. The ABI adds a dependency on
`numeric/float64_pcm16_fast`; public entrypoints, descriptor version,
coefficient generation, state layout, sample order, ring indexing and error
preflights are unchanged. The native closure has 114 functions, below the
128-function gate.

The new helper returns exactly the old helper's binary64 result for every
coefficient bit pattern and every signed PCM16 value. Its normal shortcut
uses the same integer product and nearest-even rounding, with compact block
control and fewer block arguments. Nonzero subnormal input, nonfinite input
and the extreme normal exponents use the frozen helper. See
[`float64_pcm16_fast.md`](float64_pcm16_fast.md) for its proof, exhaustive
PCM16 qualifications, fresh hardware oracle and scalar measurements. The
streaming results below are separate measurements of complete native
process calls.

### Reproducible source-bound predecessors

Before changing the production call, all 17 source, ABI and compiler-lock
files for the immediate fast-add predecessor were copied to its build
directory's `source_snapshot`. The earlier initial prepared snapshot
remains separate. `sinc_prepared_baseline.py` now recognizes two explicit,
fixed source/ABI/assembled-source profiles; existing callers retain the
`prepared_v1` default. The new `fast_add_v1` profile selects:

| Immediate predecessor input | SHA-256 |
| --- | --- |
| HIA source | `2c6f6f112479e35e2d344c3f475df4aaa693d085dd98837581dc99baf6c7fcfe` |
| ABI | `8ef9701d115ee7e4a4c3a4e1cbd5b311e5ec0b73352089ced3ad7e8c97edbb3d` |
| Assembled source | `9acff62c36f732f224e37206ea1e54da3858e6e6e678f7723f9e9a66fcd3d535` |
| Native library | `defa5e695ad232053fdb88aa9a86cf335142b26a45c114a82542e8caac17e06d` |

Both historical libraries are loaded through independent source-bound
native loaders. Their original complete dependency inventories, ABI,
compiler lock and artifact hashes are checked; passing a differently built
library under a baseline directory name does not bypass those checks.


### Exact streaming regression

A newly compiled original Rust oracle, the complete direct HIA path, the
initial prepared implementation and the immediate fast-add predecessor
all participated in the same 14-test gate. It passed with zero skips in
64.213 seconds:

- 124 original scenarios and 609 lifecycle steps were replayed against the
  fresh original Rust library; 23,349 PCM samples had maximum observed
  error 0 LSB.
- 3,451 operations matched the direct HIA implementation exactly.
- The same 3,451 operations matched the initial prepared artifact and,
  separately, the fast-add predecessor, including entire state bytes,
  observation snapshots, work-buffer contents, status and PCM output.
- The existing fragmentation, multichannel, backpressure, failed flush
  recovery, reset, cross-stream bank sharing, execution-path switching,
  oversized-period direct fallback, descriptor/configuration failures,
  mutable-owner alias guards and unaligned-buffer checks remained enabled.

The exact helper substitution preserves the complete HIA pipeline's output;
it does not strengthen the separate finite qualification of the sinc
polynomial against original Rust into a proof over all signals or rates.

### Paired complete-call benchmark with the timing lock

The benchmark loads the source-bound fast-add predecessor and the new
compact-multiply implementation in one process. It reuses the previous
`run_case` implementation, including per-call alternating order and strict
state/work/PCM/bank comparison. The new benchmark wrapper requires an
exclusive `native-timing.lock` and refuses to overwrite an existing result.
Its result records both native receipts and hashes of all three support
scripts, including the reused call driver.

There are three repetitions of 20 process calls plus flush for each of the
same eight configurations, giving 504 compared pairs. Each path has an
independent state and work buffer; the native banks are byte-identical and
remain immutable. Native bank initialization and state attachment are timed
separately before each repetition. Allocation, size queries and comparison
are outside the native-call timing. All native guards remain included.

Observed on ai395 during 2026-12-14T14:00:32.073964+00:00 to 2026-12-14T14:00:38.653819+00:00. Times are milliseconds.

| Input → output | Channels | Chunk ms | Previous p50 | Compact p50 | Compact p95 | Compact max | Compact calls over duration |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8000 → 16000 | 1 | 5 | 1.022 | 0.896 | 0.912 | 0.932 | 0/60 |
| 8000 → 16000 | 1 | 10 | 2.050 | 1.795 | 1.837 | 1.860 | 0/60 |
| 8000 → 16000 | 1 | 20 | 4.129 | 3.610 | 3.659 | 3.668 | 0/60 |
| 8000 → 48000 | 1 | 5 | 2.987 | 2.606 | 2.640 | 2.669 | 0/60 |
| 8000 → 48000 | 1 | 10 | 5.949 | 5.151 | 5.264 | 5.359 | 0/60 |
| 8000 → 48000 | 1 | 20 | 11.869 | 10.321 | 10.423 | 10.439 | 0/60 |
| 44100 → 48000 | 2 | 10 | 12.400 | 10.861 | 10.907 | 10.930 | 60/60 |
| 48000 → 8000 | 2 | 10 | 10.683 | 9.136 | 9.212 | 9.221 | 0/60 |

Complete-call median improvements are 1.140x–1.169x against the immediate
fast-add predecessor. The 48 kHz → 8 kHz stereo configuration now has all
60 measured 10 ms process calls below their input duration: 9.136 ms
median and 9.221 ms maximum. The 44.1 kHz → 48 kHz stereo configuration
still exceeds 10 ms on all 60 calls, at 10.861 ms median and 10.930 ms
maximum. That remaining gap is explicit. All six mono rows remain below
their input durations. These are observations on the recorded host,
not a cross-platform, scheduler or device real-time guarantee.

The scalar speedups do not predict the entire pipeline speedup. Whole-call
times still include sample addressing, coefficient reads, loop control,
exact addition and normalization, and the state machine. No precision or
guard was removed to improve the measurements.

Full observations, separate bank-init/attach distributions, flush timings,
per-call wall/CPU times and output hashes are preserved in
`hia/tests/data/sinc_prepared_pcm16_fast_benchmark_ai395.json`. The earlier
benchmark JSON files are retained as independent historical measurements.

| Compact-multiply integrated artifact | SHA-256 |
| --- | --- |
| HIA source | `b2deea377d6923545cda61190fef5ac32d47ec788c2904503f1913650fd7e804` |
| ABI | `96a282fff73ba738f52f0277ef640f486f8a2f058452de6a5b09003e386e1872` |
| Assembled source | `6407725c9f50809df628d31dfd93100a0a464b4d963294103685332e1d7730cf` |
| Native library | `aedd366bf4212c5b541f7d2d630bff5eb79ea9919b40ef33e9a07440e30fba31` |
| Fresh original Rust oracle | `50db561b814c04bfcc4affdaaf2e2362d19a27bb1771a1c9af5f69a7c6320864` |
| Paired benchmark JSON | `8ea750cee0e1287db00290415c7d1a9c962d6acd652c9f25e78804270390f67b` |

Reproduction after building the three native modules
`audio/sinc_prepared_stream`, `audio/sinc_cached_stream` and `audio/sinc`
into a new build directory:

```sh
python3 -B hia/tests/build_sinc_oracle.py --rustc /path/to/rustc --output /path/to/fresh-original
PIPECAT_HIA_BUILD_DIR=/path/to/new-build \
PIPECAT_SINC_PREPARED_ORACLE=/path/to/fresh-original/libsinc_oracle.so \
PIPECAT_SINC_PREPARED_BASELINE_BUILD=/path/to/initial-prepared-build \
PIPECAT_SINC_PREPARED_FASTADD_BASELINE_BUILD=/path/to/fast-add-prepared-build \
python3 -B -m unittest discover -s hia/tests -p test_sinc_prepared_stream_native.py -v
python3 -B hia/tests/benchmark_sinc_prepared_pcm16_fast.py \
  --build /path/to/new-build --baseline-build /path/to/fast-add-prepared-build \
  --timing-lock /path/to/shared/native-timing.lock --output /path/to/new-result.json
```

Both historical build directories must contain their source-bound
`source_snapshot`; capture a snapshot against that historical checkout
before modifying the checkout. The fast-add snapshot uses
`sinc_prepared_baseline.py --profile fast_add_v1`. A snapshot made from a
different current source tree is rejected.


## Exact accumulator loop control rewrite

The following refinement changes only the private `_sps_accumulate`
function. The public API and ABI dependency list are unchanged. Native
coefficient generation, descriptor version, state-machine preflights,
arithmetic helpers, per-channel accumulation order, output normalization and
work-buffer writes remain the same.

The accumulator now carries the current coefficient byte offset and
absolute signed sample index directly. It tests for another iteration after
each term, instead of forwarding the same invariants through separate
loop, weight, index, ring and increment blocks. The function has five blocks
instead of eight. A steady non-skipped term with a nonnegative sample index
previously transferred 77 HIA block arguments through six transitions;
the new loop transfers 23 through two. Those counts describe source-level
block arguments, with a borrowed buffer counted once; they are not claims
about a universal machine-cycle cost.

The skip marker retains an explicit branch. No floating-point operation or
PCM load is performed for a skipped weight, and the prior accumulator bits,
including either signed zero, are returned unchanged when the final weight
is skipped. This keeps the original skip semantics direct.

### Loop and sample-address equivalence

For radius `r`, channel-row address `row`, fixed `center` and iteration
`n = 0 ... 2r`, the new loop has:

```text
coefficient address = row + 8*n
signed sample index = center - r + n
last coefficient address = row + 16*r
```

The previous offset was `-r+n`; its coefficient address was
`row+8*(offset+r)`, and its sample index was `center+offset`.
Thus both implementations read the same coefficient and sample on every
non-skipped term, in the same sequence. Incrementing the byte offset by
eight and testing it against the last coefficient address executes exactly
`2r+1` iterations. The following weight-sum field is never read by this
loop.

For a nonnegative sample index, both versions use
`min(index,total-1) % capacity` to select the ring slot. A negative index
selects the first-frame address. The new version computes a candidate ring
address before this selection. Under the existing validated-state
precondition, `total >= 1`, `capacity > 0` and every selected slot lies
within the ring extent, so computing the unselected candidate cannot cause
a division-by-zero or out-of-bounds access. Only the selected address is
loaded. The first-frame and ring base addresses and channel offsets are
unchanged.

The prepared emit path is the only caller of this private helper. It enters
the helper only when an output frame is required, after public state,
descriptor, configuration and capacity validation. Valid prepared banks
already bound the complete coefficient row within the maximum 1 MiB
extent. This argument uses the documented valid-state and immutable-native
bank lifecycle contract; descriptor shape alone still does not establish
numerical provenance.

All exact multiplication and addition calls retain their previous order.
`_sps_emit` still writes each channel's final accumulator once, preserving
the complete work buffer as well as the final PCM.

The direct-native compiler's recorded accumulator frame shrank from
1,312 to 928 bytes. The full native closure remains 114 functions. This is
a control-flow refinement; it adds no approximate arithmetic and changes
no fallback or owner policy.

### Original and historical execution qualification

Before editing the accumulator, the immediate compact-PCM16 implementation
was captured with all 19 source, ABI and compiler-lock files in its own
`source_snapshot`. The baseline loader adds an explicit
`pcm16_fast_v1` profile, preserving both earlier profiles and their default
behavior.

A fresh original Rust library was compiled for this refinement. The native
gate passed 14/14 tests with zero skips in 66.122 seconds. It replayed
124 original scenarios / 609 steps and compared 23,349 PCM samples with
maximum observed error 0 LSB. In addition, 3,451 operations were compared
byte for byte against each of the direct HIA path, the initial prepared
implementation, the fast-add predecessor and the compact-PCM16 predecessor.
Every comparison included full state, snapshot, work buffer, status and
PCM; the complete lifecycle, owner, capacity and malformed-descriptor
matrix stayed enabled.

### Paired process-call measurements

The benchmark again compares the immediate predecessor and new implementation
inside one process, alternating their order at every call while holding
the shared timing lock. It retains all startup calls and uses the same
eight configurations, three repetitions, 20 process calls and final flush,
for 504 exact pairs. Initialization and state attachment are separate
timings; all native public guards remain inside the measured calls.

Observed on ai395 during 2026-12-14T14:13:03.405643+00:00 to 2026-12-14T14:13:08.449952+00:00.
Times are milliseconds.

| Input → output | Channels | Chunk ms | Previous p50 | New p50 | New p95 | New max | New calls over duration |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8000 → 16000 | 1 | 5 | 0.766 | 0.668 | 0.687 | 0.688 | 0/60 |
| 8000 → 16000 | 1 | 10 | 1.532 | 1.339 | 1.347 | 1.348 | 0/60 |
| 8000 → 16000 | 1 | 20 | 3.049 | 2.664 | 2.683 | 3.082 | 0/60 |
| 8000 → 48000 | 1 | 5 | 2.172 | 1.882 | 1.925 | 1.932 | 0/60 |
| 8000 → 48000 | 1 | 10 | 4.362 | 3.781 | 3.800 | 3.835 | 0/60 |
| 8000 → 48000 | 1 | 20 | 8.710 | 7.540 | 7.577 | 7.644 | 0/60 |
| 44100 → 48000 | 2 | 10 | 9.249 | 8.096 | 8.187 | 8.282 | 0/60 |
| 48000 → 8000 | 2 | 10 | 7.641 | 6.659 | 6.774 | 6.833 | 0/60 |

The new loop's median service-time improvement against the immediate
predecessor is 1.142x–1.155x in these paired observations. All 480 measured
process calls complete within their respective input chunk durations,
including both stereo 10 ms configurations. The observed stereo maxima are
8.282 ms for 44.1 kHz → 48 kHz and 6.833 ms for 48 kHz → 8 kHz.

Cross-run host variation is visible and must not be attributed to this code
change. In the earlier compact-multiply run, its 44.1 kHz → 48 kHz median
was 10.861 ms; the very same artifact is 9.249 ms as this run's predecessor.
The recorded one-minute load before measurement changed from 3.252 to
0.629. This association does not by itself prove the cause of the timing
difference, but it prevents interpreting the entire historical reduction as
the loop rewrite's effect. The defensible code comparison is the same-process
paired 9.249 → 8.096 ms result, with both artifacts verified by source and
native-library hashes.

These measurements close the two previously observed stereo service-time
gaps for this recorded host/run. They do not establish worst-case real-time
behavior under arbitrary scheduler load or on other hardware. The shared
lock excludes cooperating performance and full-regression jobs; it does
not isolate the host from unrelated workloads.

Preparation remains outside the streaming timing. Native bank-init medians
are about 1.404 ms for 8 → 16 kHz, 4.278–4.286 ms for 8 → 48 kHz,
115.554 ms for 44.1 → 48 kHz and 4.151 ms for 48 → 8 kHz. New state
attachment is about 0.009–0.014 ms median. This makes the one-time
44.1 → 48 kHz preparation cost explicit instead of hiding it in steady-state
throughput. Individual preparation, process and flush observations, wall/CPU
times and output hashes are in
`hia/tests/data/sinc_prepared_loop_benchmark_ai395.json`.

| Loop-refined artifact | SHA-256 |
| --- | --- |
| HIA source | `2210f389559fdd3ded5689d31cdba7f85e4ac622228400b2bb2841b87e5f8cd1` |
| Unchanged ABI | `96a282fff73ba738f52f0277ef640f486f8a2f058452de6a5b09003e386e1872` |
| Assembled source | `15bf28cef3d6b8e3b8d92c0e0f752a14ff19198f3d100f7e7c82cc0a71ba63cd` |
| Native library | `975ad85d90d933bb03b0ad7cdd63256faad491bfb7a68cef2839b300a00fae48` |
| Fresh original Rust oracle | `ca3071c5ad9980f643315d57c9761e497f98c6bdd35ffa78671024ff5083bbb1` |
| Paired benchmark JSON | `f407b709879c5c478b1b647addc2849d688f57c02ff0fc6b43a36fa211a52e14` |

Run the same 14-test gate with the fresh original oracle and all available
historical builds. In addition to the earlier baseline variables, set
`PIPECAT_SINC_PREPARED_PCMFAST_BASELINE_BUILD` to the compact-PCM16 build
whose source snapshot was captured using
`sinc_prepared_baseline.py --profile pcm16_fast_v1`. The benchmark compares
this immediate predecessor:

```sh
python3 -B hia/tests/benchmark_sinc_prepared_loop.py \
  --build /path/to/loop-build --baseline-build /path/to/compact-pcm16-build \
  --timing-lock /path/to/shared/native-timing.lock --output /path/to/new-result.json
```
