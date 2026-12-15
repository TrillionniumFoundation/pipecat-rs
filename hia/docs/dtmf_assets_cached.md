# Fixed DTMF resources through the native phase cache

`audio/dtmf_assets_cached.hia` composes the frozen [dtmf_assets](dtmf_assets.md) pack validator and WAV parser with [sinc_cached](sinc_cached.md). The host supplies the same immutable pack and owned scratch/output ranges. Selection, SHA-256, WAV parsing, rate admission, phase-bank construction and PCM rendering all run in native HIA.

The original WAV data remain the source. The frozen `pc_dtmf_asset_load` entry and streaming resampler remain separate.

## API

| Entry | Result |
| --- | --- |
| `pc_dtmf_asset_cache_bytes(rate:u32)` | Required optional bank bytes for 8000 Hz input, zero for identity/oversized period, or rate/ratio error |
| `pc_dtmf_asset_load_cached(pack:readbuf,key:u32,rate:u32,cache:mutbuf,output:mutbuf,work:mutbuf)` | Complete PCM byte count or Core/owner error |

Key ordinals follow original `KeypadEntry::ALL` order: `1,2,3,4,5,6,7,8,9,0,#,*`. The pack contains twelve complete 8078-byte original WAVs, totaling 96936 bytes. Each holds 4000 mono PCM16LE frames at 8000 Hz. The whole pack must match SHA-256:

```text
9a0f6c542afb0f382de4e725b958c51e069066bd9fde8a0671f326ff07c7d0d1
```

The native loader recomputes this digest on every call. It accepts no host-supplied hash or reusable validity flag. The frozen native range parser validates the selected WAV; that exact PCM subrange then enters the cached resampler. Output rates are 125 through 512000 Hz inclusive. Required output bytes are `2*floor((rate+1)/2)`.

Work must have at least 96 bytes for SHA-256. The integrity helper temporarily uses then restores them. This new entry needs no ring-state argument and uses no work accumulator: **the entire work range remains unchanged on success and failure**.

Cache is optional scratch. A fitting complete bank is rebuilt in HIA; short capacity or a period requiring over 1 MiB selects native direct fallback. Zero cache length is valid. Cache, output and work cannot overlap one another or the pack.

The shared resource admission and metadata functions now live in
`audio/dtmf_assets_core`; their function bodies are unchanged. This module
depends on that core and `audio/sinc_cached`, without pulling in the default
loader's private allocation path. Its original public export set and signatures
are unchanged, and its closed program contains 121 functions / 8175 operations.

The default stateful resource loader now also uses an optional privately owned
phase bank, as described in [dtmf_assets.md](dtmf_assets.md). Existing comparisons
named `direct` in this module's tests and benchmark select that default API;
they no longer guarantee an uncached rendering path. The historical timing
observations below remain bound to their recorded earlier artifacts. Independent
old-versus-new default behavior is retained separately through preserved direct
machine-code controls, including complete state and work bytes. Explicit short
or zero cache in this API still selects its original native uncached path.

## Mutation and errors

Key/pack length, selected WAV structure, rates, output capacity and work capacity are checked before lasting mutation. The whole-pack hash check restores work even on integrity failure. The range resampler then performs its own bounds/capacity preflight.

| Outcome | Cache | Output | Work |
| --- | --- | --- | --- |
| Any failure | Unchanged | Unchanged | Unchanged |
| 8000 Hz identity | Unchanged | Selected 8000 PCM bytes | Unchanged |
| Cache-capable success | Bank prefix rebuilt | Returned PCM prefix | Unchanged |
| Native direct fallback | Unchanged | Returned PCM prefix | Unchanged |

Unused tails and canaries remain unchanged. Core errors retain the frozen owner's meanings: KEY `0x80000001`, SMALL `0x80000002`, RATE `0x80000003`, PACK `0x80000004`, RATIO `0x80000005`, FORMAT `0x80000006`. Owner errors occupy the high 32 bits before Core executes. Selected-WAV structure versus full-pack hash error order is inherited.

## Tests and numerical qualification

Tests verify the existing mandatory 34-case corpus from actual original `load_dtmf_audio`, bound to source files and all twelve WAVs. It contains every key at 8000 and 16000 Hz, plus 125,126,1000,4000,8001,11025,22050,44100,48000 and512000 Hz. The last case renders all 256000 samples.

Further checks compare old and new HIA bytes, exercise empty/short cache fallback, mutate selected and unselected resources, reject malformed WAVs and invalid keys/rates/capacities atomically, preserve all SHA work bytes, and check owner rejection and unaligned ranges. Optional `PIPECAT_DTMF_ASSETS_ORACLE` re-executes original Rust. Retained controls always run.

The cache equivalence argument in `sinc_cached.md` preserves the prior HIA computation and its finite at-most-1-LSB Rust qualification. It does not assert universal bit equality to every Rust platform's libm.

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
PIPECAT_DTMF_ASSETS_ORACLE=/absolute/path/to/libdtmf_assets_oracle.so \
python3 -m unittest discover -s hia/tests -p test_dtmf_assets_cached_native.py -v
```

## Reproducible latency observations

`hia/tests/benchmark_sinc_cached.py` loads source-bound direct and cached libraries into one process and runs counterbalanced pairs. Both calls include native full-pack SHA-256, WAV parsing, rate decisions and complete PCM rendering. The cache bank is rebuilt inside the timed call. Caller allocations and Python result inspection are outside timing. Every pair must produce identical PCM.

```sh
python3 hia/tests/benchmark_sinc_cached.py \
  --cached-build /absolute/path/to/cached-build \
  --direct-build /absolute/path/to/direct-build \
  --rate 16000 --rate 48000 --repetitions 3 \
  --output /absolute/path/to/observations.json
```

Observations qualify this host and workload. They do not establish streaming latency, other CPU targets, arbitrary channels/rate pairs or universal real-time behavior. Large relatively-prime rate periods can select direct fallback; rebuilding large banks for short input can also be expensive. Measured results and source hashes follow.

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
