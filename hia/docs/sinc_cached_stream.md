# Native streaming sinc with a rebuilt phase bank

`audio/sinc_cached_stream.hia` adds a phase-cached streaming path to the existing bounded native sinc owner. It preserves the original byte-stream decoder, ring layout, admission order, output sizing, backpressure, sample history retirement, flush recovery and reset behavior. Decoding, bank construction, sample arithmetic and PCM output all execute in HIA machine code.

The frozen `audio/sinc` module remains the state owner and reference path. The new module depends on `audio/sinc_cached` for the periodic bank builder and on `numeric/float64_pcm16` for exact weight-times-i16 multiplication. No host-generated weights/PCM or trusted cache validity token is accepted.

## API and lifecycle

| Entry | Result |
| --- | --- |
| `pc_sinc_cached_stream_cache_bytes(input:u32, output:u32)` | Optional complete bank bytes, zero for identity/oversized bank, or rate/ratio error |
| `pc_sinc_cached_stream_process(state:mutbuf, input:readbuf, output:mutbuf, work:mutbuf, cache:mutbuf)` | Emitted PCM byte count or Core/owner error |
| `pc_sinc_cached_stream_flush(state:mutbuf, output:mutbuf, work:mutbuf, cache:mutbuf)` | Emitted tail byte count or Core/owner error |

Use the frozen `pc_sinc_state_bytes`, `pc_sinc_init`, `pc_sinc_process_required`, `pc_sinc_flush_required`, `pc_sinc_snapshot` and `pc_sinc_reset` entries from `audio/sinc` for lifecycle, sizing and observation. State layout is unchanged. A caller can switch between direct and cached process/flush on the same valid state; cache contents carry no stream state. Reset need not clear the optional bank.

The existing bounded profile remains: nonzero u32 rates, 1–64 channels, inclusive output/input ratio `1/64..=64`, bounded total-frame counter and at most 1 MiB per borrowed range. All ranges may be unaligned. Input may end at any byte boundary. Incomplete interleaved frames remain pending until a later process call supplies the rest.

Each nonidentity process call preserves lookahead. Successful flush uses the original nearest total output-frame count with halves rounded up, emits the tail and resets runtime state. Flush with incomplete input returns FRAME and preserves state; later process calls can complete it and retry. Reset discards history and pending bytes as before.

Core low-word errors are the existing FRAME `0x80000001`, CAPACITY `0x80000002`, RATE `0x80000003`, CHANNELS `0x80000004`, RATIO `0x80000005`, OVERFLOW `0x80000006` and invalid STATE `0x80000007`. Process/flush first validate existing state; configuration errors arise when constructing/querying the owner. Borrowed high-word errors 1,2,3,4 cover extent, null, address wrap and alias refusal before Core execution.

Process checks all five ranges: state, input, output, work and cache. Flush checks state, output, work and cache. No nonempty mutable range may alias another range.

## Native rebuild, fallback and mutation

The bank shape, exact remainder/gcd row index, excluded-offset sentinel and ordered normalizer are defined in [sinc_cached.md](sinc_cached.md).

Before writing the bank, the new entry performs the frozen `pc_sinc_validate`, `pc_sinc_needed` and `pc_sinc_buffers_fit` preflight. If the call emits nonzero PCM, rates differ, and the complete bank fits both 1 MiB and supplied capacity, native code rebuilds every row. Previous contents are ignored.

A short cache or a bank over 1 MiB directly calls frozen `pc_sinc_process` or `pc_sinc_flush`; cache remains unchanged. Identity and zero-output calls use the same direct path. Zero-length cache is accepted. Output/work capacity shortage never partially consumes input or advances state.

When output is nonzero and rates differ, work still needs `channels*8` bytes. Its accumulators and final contents match the direct owner exactly. Identity and zero-output operations retain the original work exemption.

| Outcome | State | Output | Work | Cache |
| --- | --- | --- | --- | --- |
| Any rejection | Unchanged | Unchanged | Unchanged | Unchanged |
| Cached success | Exact original transition | Returned prefix | Exact direct accumulator prefix | Complete bank prefix rebuilt |
| Direct fallback/identity/zero-output success | Frozen direct transition | Frozen direct behavior | Frozen direct behavior | Unchanged |
| Reset through old owner | Original runtime reset | Not involved | Not involved | Not involved |

Unused tails and external canaries are preserved. Input remains read-only. Contracts assume the same valid, exclusive borrowed owner as the frozen API.

## Preserved calculation and state transition

The processing loop follows the frozen decoder: append one pending byte, admit complete interleaved frames, append to the ring, calculate the nonfinal target, emit, and retire history using the existing helper. The output loop advances remainder, center, next-output index and output cursor in the original order. Flush uses the original target helper and reset.

For each output, native remainder/gcd selects the rebuilt bank row. The optimized emitter visits each channel independently and traverses offsets from negative through positive radius in the original order. It skips identical excluded terms, accumulates in a scalar beginning with positive zero, writes that channel's final accumulator to the original work slot once, divides by the original ordered sum and applies frozen PCM rounding/saturation. Independent channels have no cross-channel data dependency; the changed traversal preserves each channel's arithmetic sequence and every observable final work byte.

The generic streaming implementation was qualified first. After that gate passed, sample conversion/multiplication was replaced with `pc_f64_mul_i16(weight_bits, sample)`. The unchanged ring sampler returns an exact i16-domain value. The dedicated exact primitive is documented in [float64_pcm16.md](float64_pcm16.md). Complete generic direct streams remain the test reference, including accumulator bytes.

Cache/state equivalence to existing HIA does not extend the underlying sine approximation's finite at-most-1-LSB Rust qualification into a universal libm proof.

## Executable qualification

The mandatory actual-original fixture contains 124 scenarios and 609 steps, including reset and incomplete-flush recovery. Tests verify source, adapter and recorder receipts. An optional fresh Rust 1.98.0 oracle re-executes every scenario.

Each new HIA operation is compared with frozen direct HIA for return status, PCM, complete state allocation, work allocation and snapshot. Snapshots and PCM are also checked against original controls. Further cases cover 1-,3-,127-,320-byte fragmentation, hostile prior bank contents, short/zero-cache fallback, output/work backpressure, incomplete-flush recovery, repeated independent streams, ring retirement, maximum counters, corrupt state, every owner alias pair/range rejection and fully unaligned ranges.

The generic gate passed **8/8 tests, 0 skips, 82.298 seconds**. After exact PCM16 multiplication was connected, the same gate passed **8/8, 0 skips, 82.998 seconds**. Each run observed:

- 124 original scenarios and 609 freshly executed original steps;
- 23349 original PCM sample comparisons, maximum observed error 0 LSB;
- 3141 new/direct HIA operations with exact PCM, full state and work bytes.

These are finite observations; the inherited original acceptance threshold remains at most 1 LSB. The final dependency-bound build is qualified below.

```sh
python3 hia/tests/build_sinc_oracle.py \
  --rustc /absolute/path/to/rustc-1.98.0 \
  --output /new/directory/sinc-original
PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
PIPECAT_SINC_CACHED_STREAM_ORACLE=/new/directory/sinc-original/libsinc_oracle.so \
python3 -m unittest discover -s hia/tests -p test_sinc_cached_stream_native.py -v
```

Live original execution is optional in ordinary regressions. Retained controls always run and are not skipped.

## Small-chunk latency protocol

`hia/tests/benchmark_sinc_cached_stream.py` measures real small PCM chunks, retaining startup, all subsequent calls and separate flush timings. One process holds independent direct/cached states and alternates call order per chunk. PCM, entire state and work must match after every pair.

The matrix is 8 kHz→16/48 kHz mono with 5,10,20 ms chunks; 44.1→48 kHz stereo with 10 ms chunks; and 48→8 kHz stereo with 10 ms chunks. Each case uses 20 chunks per stream and three streams. Allocation, size queries and Python verification are outside timing; native bank rebuild is inside. p95 uses nearest rank. Raw per-call wall/CPU times and source/artifact identities are retained.

These are unpaced service-time observations. They exclude OS scheduling deadlines, transport, provider/VAD execution and audio-device latency, and do not establish universal real-time behavior. Rebuilding a large bank for every small chunk can dominate its audio duration. Reusable bank ownership would need a separate integrity/lifetime contract.

```sh
python3 hia/tests/benchmark_sinc_cached_stream.py \
  --build /absolute/path/to/native-build \
  --chunks 20 --repetitions 3 \
  --output /absolute/path/to/observations.json
```

## Initial streaming baseline: dependency-bound gate and small-chunk latency

The initial streaming build, including the stable exact-PCM16 full-buffer cache dependency, passed **8/8 tests, 0 skips, in 83.471 seconds**. It re-executed all 609 original steps and retained 3141 exact direct-HIA operation comparisons; maximum original PCM error remained 0 LSB.

The following are target-host service times on AMD RYZEN AI MAX+ 395, Linux x86-64. Each row contains 60 process observations and three separately recorded flush calls. Timed native calls include every required bank rebuild.

| Rates (Hz) | Channels | Chunk ms | Cached p50 ms | Cached p95 ms | Cached max ms | Direct/cached p50 | Calls over chunk duration |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8000 -> 16000 | 1 | 5.0 | 5.059 | 5.158 | 5.221 | 11.88x | 55/60 |
| 8000 -> 16000 | 1 | 10.0 | 8.757 | 8.907 | 9.002 | 13.78x | 0/60 |
| 8000 -> 16000 | 1 | 20.0 | 16.176 | 16.485 | 16.538 | 14.93x | 0/60 |
| 8000 -> 48000 | 1 | 5.0 | 15.301 | 15.546 | 15.694 | 12.06x | 60/60 |
| 8000 -> 48000 | 1 | 10.0 | 26.384 | 26.779 | 27.375 | 14.03x | 60/60 |
| 8000 -> 48000 | 1 | 20.0 | 48.159 | 49.102 | 51.144 | 15.33x | 60/60 |
| 44100 -> 48000 | 2 | 10.0 | 158.315 | 159.921 | 162.381 | 2.52x | 60/60 |
| 48000 -> 8000 | 2 | 10.0 | 40.592 | 41.333 | 41.436 | 9.34x | 60/60 |

All **504 paired operations** (480 process plus 24 flush pairs) produced identical PCM, full state and work bytes. The cached 8->16 kHz mono 10/20 ms cases stayed below their chunk duration in this run. The 5 ms case and every other measured rate/channel configuration exceeded that duration in some or all calls. **This closes the streaming phase-cache behavior gate, not the real-time CPU-budget gate.** Further inner-loop and bank-lifetime work is required before claiming that broader goal.

[Raw per-call observations](../tests/data/sinc_cached_stream_benchmark_ai395.json) bind the source, artifact, script, machine/load metadata and complete wall/CPU timings. Call arrays use the file's explicit column names; pair order alternates by repetition plus call index, with flush last. Unpaced service times are not a scheduling or end-to-end audio-latency guarantee.

Initial streaming cached shared artifact SHA-256: `91514526a8e6347cf2decfea48803029708d385a8c3c2630096c381bf557262b`.

## Hoisted ring reads and scalar accumulation

The follow-up patch retains the public API, bank layout and per-call native rebuild policy. Each private emit invocation first checks whether it has work. It then reads immutable total-frame count, ring capacity, channel count, radius and rates once. Output center/remainder/next index are tracked in scalars and written back in the original per-output order. An emit invocation never appends or retires ring data; those original operations still surround it in the process loop, so the hoisted fields stay invariant while emitting.

For a signed sample index below zero, the new sampler reads the unchanged first-frame region. Otherwise it clamps to total_frames-1, uses the original absolute ring slot clamped_index % capacity, and reads little-endian i16 from 144 + 2*frame_bytes + slot*frame_bytes + 2*channel. This is exactly the frozen pc_sinc_sample addressing rule. It removes repeated header decoding from every filter term.

The channel loop now surrounds the offset loop. Per-channel multiply/add order and all roundings remain unchanged, but intermediate accumulators stay in scalar u64 bit patterns. Only the final accumulator is written to work. This removes per-term work reads/writes without changing final work, PCM, ring history or counters under the exclusive-owner contract.

The unchanged eight-test matrix passed again: **8/8 tests, 0 skips, 80.771 seconds**, 609 live original operations, 23349 original PCM sample comparisons at observed maximum 0 LSB, and 3141 exact direct-HIA state/work/PCM operations. The original benchmark JSON above is retained byte-for-byte; the follow-up measurements use a distinct file.

### Follow-up observations

The identical eight-case matrix was rerun on the same target host, with 60 process and three flush observations per case. The table compares cached p50 from the initial run with the follow-up. Each run independently counterbalanced direct/cached pairs; these are separate-run cached medians, not a same-process initial-cache-versus-follow-up-cache experiment. Raw machine/load and direct-reference timings are retained.

| Rates (Hz) | Ch | Chunk ms | Initial cached p50 ms | Follow-up p50 ms | Follow-up p95 ms | Follow-up max ms | Follow-up over duration |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8000 -> 16000 | 1 | 5.0 | 5.059 | 2.923 | 2.977 | 3.035 | 0/60 |
| 8000 -> 16000 | 1 | 10.0 | 8.757 | 4.349 | 4.381 | 4.421 | 0/60 |
| 8000 -> 16000 | 1 | 20.0 | 16.176 | 7.253 | 7.301 | 7.415 | 0/60 |
| 8000 -> 48000 | 1 | 5.0 | 15.301 | 8.712 | 8.799 | 8.831 | 59/60 |
| 8000 -> 48000 | 1 | 10.0 | 26.384 | 12.953 | 13.020 | 13.094 | 57/60 |
| 8000 -> 48000 | 1 | 20.0 | 48.159 | 21.440 | 21.543 | 21.763 | 57/60 |
| 44100 -> 48000 | 2 | 10.0 | 158.315 | 138.531 | 142.121 | 142.708 | 60/60 |
| 48000 -> 8000 | 2 | 10.0 | 40.592 | 20.375 | 20.897 | 27.953 | 60/60 |

All 504 follow-up paired operations again matched direct HIA PCM, full state and work exactly. The 8->16 kHz mono 5 ms case changed from 55/60 calls over its audio duration to 0/60. All three 8->16 kHz mono chunk sizes stayed under their durations in this run. The 8->48 kHz, 44.1->48 kHz stereo and 48->8 kHz stereo cases still exceeded their durations in many or all calls. The remaining CPU-budget gate is therefore open. This patch does not introduce a reusable trusted-bank protocol; the large-period per-call rebuild remains in place.

[Follow-up raw observations](../tests/data/sinc_cached_stream_hoisted_benchmark_ai395.json) retain every paired timing and source/artifact identity; the [initial baseline](../tests/data/sinc_cached_stream_benchmark_ai395.json) is unchanged. Final follow-up shared SHA-256: `dccebd8e6710f93eac61ebe2fd75562c4883e45c9cdc0434bb0bb37450d62a64`.
