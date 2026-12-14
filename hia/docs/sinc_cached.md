# Native full-buffer sinc phase cache

`audio/sinc_cached.hia` resamples a complete interleaved PCM16LE buffer with native HIA code. It uses the unchanged numerical primitives from `audio/sinc.hia` and adds an optional, freshly rebuilt table of periodic fractional-phase weights. The host supplies owned byte ranges and calls the borrowed ABI. It does not calculate weights, convert samples, resample audio, or provide a trusted cache-validity flag.

This is a separate full-buffer entry. It does not replace the existing streaming `process`/`flush` owner, the Rust implementation, or every application call site. The fixed-resource composition is described in [dtmf_assets_cached.md](dtmf_assets_cached.md).

## API and bounded profile

| Entry | Result |
| --- | --- |
| `pc_sinc_cached_cache_bytes(input_rate:u32, output_rate:u32)` | Required phase-bank bytes, zero for identity or an oversized bank, or a Core error |
| `pc_sinc_cached_output_bytes(input_bytes:u64, input_rate:u32, output_rate:u32, channels:u16)` | Complete output byte count or a Core error |
| `pc_sinc_cached_resample(source:readbuf, input_rate:u32, output_rate:u32, channels:u16, cache:mutbuf, output:mutbuf)` | PCM byte count or a Core/owner error |

Rates must be nonzero. The ratio is in the original inclusive `1/64..=64` interval. Channels are in `1..=64`, the existing bounded HIA owner profile; the original Rust format permits larger channel counts. Each borrowed range is at most 1 MiB, input must contain whole interleaved frames, and complete output must fit one 1 MiB range. Ranges may be unaligned.

The output frame count is the original nearest count, with exact halves rounded up:

```text
floor((input_frames * output_rate + floor(input_rate / 2)) / input_rate)
```

Empty input and an accepted input whose rounded output count is zero return zero without writing either mutable range. Equal-rate input is copied byte-for-byte. A whole-buffer call ends at the original flush boundary: beginning and ending filter edges repeat the nearest input frame.

| Core low word | Meaning |
| --- | --- |
| `0x80000001` | Incomplete interleaved input frame |
| `0x80000002` | Insufficient output capacity |
| `0x80000003` | Zero input or output rate |
| `0x80000004` | Channel count outside `1..=64` |
| `0x80000005` | Ratio outside `1/64..=64` |
| `0x80000006` | Input/output exceeds the complete-buffer extent profile |

Configuration validation preserves the original order: input rate, channels, output rate, then ratio. Extent, whole-frame, target extent and output capacity checks follow. Borrowed owner validation occurs first: the high 32 bits report range extent, null, address wrap or alias refusal as 1,2,3,4. All nonempty mutable ranges must be disjoint from source and one another.

## Phase bank and native fallback

Let `I,O` be the rates and `g=gcd(I,O)`. The period is `P=O/g`. The original cutoff is `min(O/I,1)*0.94` in binary64, and radius is `r=ceil(32/cutoff)`. A complete bank occupies:

```text
P * (2*r + 2) * 8 bytes
```

Each row contains `2*r+1` little-endian u64 weight words for offsets `-r..=r`, followed by the ordered binary64 weight sum. The row index is `remainder/g`, where `remainder=(output_frame_index*I)%O`. A row's fraction is therefore `(row_index*g)/O`, even when output visits rows in a different order.

Every call using the cache rebuilds all rows natively before rendering. Initial contents are ignored. No previous call or host-created table is trusted. Excluded offsets from the original `abs(distance)>=r` test use private sentinel `0x7ff8000000000001`; rendering skips the term. Storing numerical zero would change the original operation sequence and is avoided.

If the bank exceeds 1 MiB, the size query returns zero and rendering calculates the same weights directly in HIA. The same direct path applies if the supplied cache is smaller than the complete bank. A zero-length cache is valid. Short cache capacity is a performance choice, not an error. In fallback the cache remains entirely unchanged.

The full bank is rebuilt even for short nonempty buffers. A large table can cost more than the weights needed by a short input. Direct fallback also recomputes weights independently per channel to avoid a further mutable workspace. These are performance limits; a later streaming/cache owner can address them separately.

## Mutation contract

Configuration, frame, extent and output-capacity failures precede any mutable writes. Borrowed owner rejection precedes Core execution.

| Outcome | Cache | Output |
| --- | --- | --- |
| Any rejection | Unchanged | Unchanged |
| Successful empty/zero-target call | Unchanged | Unchanged |
| Successful identity copy | Unchanged | Returned prefix written |
| Successful native direct fallback | Unchanged | Returned prefix written |
| Successful phase-bank path | Required bank prefix rebuilt | Returned prefix written |

Unused tails and external canaries remain unchanged. Input is always read-only. The private `_scc_resample_range` permits native composition with a validated PCM subrange in the fixed-resource pack; it is not a borrowed public entry.

## Why cache and direct HIA yield identical PCM bytes

Write `A=I/g` and `k=qP+p`. Then:

```text
k*I = q*A*O + p*I
center(k) = q*A + floor(p*I/O)
remainder(k) = (p*I) % O
```

Remainder and fractional position repeat after `P` outputs. Remainder and output rate are at most u32; conversion to binary64 is exact. The same division yields the same fraction bits per phase. Fixed cutoff and radius give identical operands and operations for offset conversion, distance subtraction, skip decision, sinc/window evaluation and weight multiplication.

The bank builds its weight sum in the same ascending-offset order. Rendering preserves ascending-offset multiply/add order independently for each channel, uses identical sample clamp, and applies the same division, rounding and saturation. Channels have independent accumulators, so visiting channels outside the offset loop changes no per-channel operation sequence. Excluded terms are actually skipped. With the ordinary valid-owner contract, the output is byte-equivalent to frozen direct HIA for admitted complete inputs.

This cache-equivalence argument does **not** upgrade the sine polynomial's finite Rust qualification to a universal libm theorem. Source-bound Rust differential comparisons retain the qualified threshold of at most 1 PCM LSB.

## Executable qualification

Tests reuse 120 complete-stream cases from immutable original Rust fixture `sinc_original_golden.json`. Four reset/incomplete-stream lifecycle cases are excluded because they have no single full-buffer meaning. The fixture and source/adapter/recorder receipt are verified. Concatenated original output is compared against one-shot output; frozen direct HIA `process` plus `flush` also runs for exact byte comparison.

Additional checks cover selected phase-bank weights and ordered sums, uint32 rate edges, ratio limits, 1–64 channels, short frames, signed multichannel audio, zero/short/oversized-period fallback, arbitrary initial scratch bytes, output capacity, aliases, invalid pointers, unaligned ranges and a real 1 MiB PCM output.

A separate test-only oracle calls complete original Rust `resample_pcm16` from byte-for-byte copies of `pcm.rs`, `stream.rs` and `resample.rs`. Its adapter adds C transport, error mapping and bounded owner limits. Target-length arithmetic is only a preflight bound; original Rust alone generates PCM. A receipt binds original sources, adapter, builder, exact Rust 1.98.0 compiler and artifact hashes. Neither Rust nor Python is a production numerical dependency.

```sh
python3 hia/tests/build_sinc_cached_oracle.py \
  --rustc /absolute/path/to/rustc-1.98.0 \
  --output /new/directory/sinc-cached-oracle
PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
PIPECAT_SINC_CACHED_ORACLE=/new/directory/sinc-cached-oracle/libsinc_cached_oracle.so \
python3 -m unittest discover -s hia/tests -p test_sinc_cached_native.py -v
```

The live oracle is optional in ordinary regressions. Retained actual-original comparisons always run, with no skips. Measured qualification results follow.

## Recorded gate result

On the pinned Linux x86-64 environment, the combined two-module live gate
passed **13/13 tests, 0 skips**, in **162.840 seconds**.

The seven full-buffer tests executed **201 live original Rust calls** and
compared **1,106,148 PCM samples** across live and retained controls, with
observed maximum error **0 LSB**. They also executed **152 complete
direct-HIA comparisons**, all byte-identical. The mandatory corpus contains
120 original cases. The real 1 MiB nonidentity output profile passed.

The six fixed-resource tests executed **60 live original Rust calls** and
compared **1,054,621 PCM samples**, observed maximum **0 LSB**, with
**14 byte-identical direct-HIA comparisons** and all 34 retained original
resource cases. These measurements are finite executed evidence; the
qualified acceptance threshold remains at most 1 LSB.

The full-buffer Rust oracle artifact SHA-256 was
`d0f3f1e696e5e03137edb470c6037e3c5f8e8db0c0e1fc1cdc30c9758e3a2ba0`.
It used Rust 1.98.0 and complete unchanged original source modules.

## Target-host latency observations (2026-12-14)

Observed on AMD RYZEN AI MAX+ 395, Linux x86-64, 32 logical CPUs, glibc 2.43 and Python 3.14.4. Calls use the pinned direct-machine-code HIA artifacts and identical original pack. Every input is one 500 ms mono resource at 8000 Hz.

| Output rate | Paired observations | Direct seconds | Cached seconds | Direct/cached | Bank bytes |
| --- | --- | ---: | ---: | ---: | ---: |
| 16000 Hz | 3, median | 6.010799 | 0.171935 | 34.96x | 1152 |
| 48000 Hz | 3, median | 18.341015 | 0.509235 | 36.02x | 3456 |
| 512000 Hz | 1, single observation | 200.834061 | 5.069822 | 39.61x | 36864 |

All seven pairs produced identical PCM bytes. The 512000 Hz row is one paired observation, not a repeated latency estimate. The 48000 Hz cached median still slightly exceeds the 0.5-second input duration; the high-rate case remains slower than that duration. Streaming process/flush throughput and all-profile real-time behavior remain separate gates.

Raw paired wall/CPU timings, machine/load metadata, script digest, source hashes and artifact hashes are retained in [the 16/48 kHz observations](../tests/data/sinc_cached_benchmark_ai395.json) and [the 512 kHz single observation](../tests/data/sinc_cached_benchmark_512k_ai395.json).
