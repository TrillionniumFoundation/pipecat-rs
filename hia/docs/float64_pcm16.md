# Exact binary64 multiplication by PCM16 in native HIA

`numeric/float64_pcm16` specializes a common sinc-resampling operation:

```text
pc_f64_mul_i16(weight_bits: u64, sample: i16) -> u64
```

For every u64 weight encoding and every signed 16-bit sample, its result is
bit-equivalent to the frozen HIA composition:

```text
pc_f64_mul(weight_bits, pc_f64_from_i64(sign_extend_i16(sample)))
```

The fast path uses an exact integer product and one nearest-even rounding step.
It does not approximate the coefficient or sample with a fixed-point value.
The full zero, subnormal, infinity, NaN, overflow, and signed-zero contract is
retained through the existing `numeric/float64_ops` dependency. That dependency
is unchanged. This module supplies a building block; it does not itself change
any sinc processor, cached filter, DTMF asset, or migration status.

## Interface and special values

The function uses the ordinary SysV AMD64 scalar ABI. `weight_bits` is the raw
IEEE binary64 bit pattern. `sample` is an actual `i16`, from -32768 through
32767. The result is another raw binary64 bit pattern. There are no caller
buffers, capacity parameters, mutable globals, or allocations.

The public domain covers **all** weight encodings. No caller-side range check
or coefficient preparation is needed:

- With a nonzero sample and a normal weight whose biased exponent is 1–2030,
  the specialized integer path runs.
- A normal weight multiplied by sample zero returns the weight's signed zero,
  including normal weights above the fast-path exponent range.
- A zero, subnormal, infinity, NaN, or remaining high-exponent weight uses the
  unchanged `pc_f64_from_i64` followed by `pc_f64_mul` path.

Consequently infinity times zero and every NaN input still return the frozen
positive quiet NaN, `0x7ff8000000000000`. A finite product that overflows still
produces the correct signed infinity. The module preserves the established
NaN canonicalization policy; it does not promise hardware NaN payload/sign
propagation, floating exception flags, or an alternate rounding mode.

All production calculations are integer HIA. The native object imports only
`abort`, the compiler's checked-operation trap hook, inherited from the
composed integer arithmetic implementation. No math, floating conversion,
allocator, C arithmetic, Rust arithmetic, Python arithmetic, LLVM backend, or
handwritten assembly is used at production runtime. The source-bound build
continues to use the repository's pinned compiler and ordinary ELF linker.

## Exact product and rounding

For an admitted normal coefficient, let `E` be its biased exponent and let
`M` be its 53-bit significand, including the implicit leading one. The sample
magnitude `N` lies in 1–32768. Sign extension to i64 before negation makes
`sample == -32768` safe.

The implementation finds `k = floor(log2(N))` with four bounded binary tests
at 8-, 4-, 2-, and 1-bit steps. It sets:

```text
S = 15 - k
n = N << S
```

Thus `n` lies in 32768–65535. The exact product `M*n` occupies at most 69 bits.
Two 32-bit limbs of `M` reconstruct it without requiring a u128 primitive:

```text
a = (M & 0xffffffff) * n
b = (M >> 32) * n
L = (a + (b << 32)) mod 2^64
H = (b >> 32) + carry_from_the_low_addition
```

The low-addition carry is required; omitting it changes some otherwise ordinary
PCM products. `q` is 16 when `H >= 16`, otherwise 15. Keeping the product above
bit `q` produces a 53-bit significand:

```text
R = (L >> q) | (H << (64 - q))
remainder = L & ((1 << q) - 1)
```

`R` is incremented when the remainder is greater than half an ULP, or exactly
half and `R` is odd. A carry to `2^53` shifts `R` right once and increments the
exponent. The new biased exponent before that final carry is `E + q - S`.
The conservative input cutoff of 2030 keeps this path within normal finite
output exponents, including the rounding carry. Lower-bound normal products
cannot underflow because the nonzero sample magnitude is at least one.

The output sign is the coefficient sign XOR the sample sign. All shifts have
explicitly bounded amounts. The fast path has no normalization loop, no
allocation, and no generic integer-to-binary64 conversion. Calls outside it
retain the full existing arithmetic behavior.

`generate_float64_pcm16.py` contains the readable typed algorithm and its small
SSA assembly author. It reproduces both the committed HIA and ABI sidecar;
`--check` compares exact bytes. This generator is not part of production
execution.

## Independent qualification

`float64_pcm16_oracle.rs` is an **independent scalar hardware binary64 oracle**,
not extracted Pipecat source. It computes an ordinary Rust `f64 * f64` after
converting the exact i16 sample. Its raw result bits are retained until the
comparison applies the same explicit NaN canonicalization policy as
`float64_ops`. It also drives the actual loaded HIA function pointers through
exhaustive and batch comparisons; it never substitutes for the production
entry point.

The builder pins Rust release 1.98.0 and binds the oracle source, builder,
compiler binary/version, and shared-library hash. Qualification checks MXCSR
for nearest-even rounding, disabled FTZ/DAZ, and masked floating exceptions.
Python controls separately check nearest-even and subnormal behavior. The HIA
implementation itself is independent of those hardware floating settings.

The seven native tests cover:

| Qualification family | Cases |
| --- | ---: |
| Every one of 65,536 PCM16 values for 88 representative weights | 5,767,168 |
| Every encoded exponent, both signs, multiple significands and representative samples | 98,304 |
| Deterministic random raw-u64 coefficients and PCM16 samples | 100,000 |
| Directed halfway, normalization and split-product carry inputs | 23,160 |
| Zero sample across all exponents, three significands and both signs | 12,288 |
| Separate Python hardware controls | 8,940 |
| Total comparisons with the frozen HIA composition | **6,009,860** |

The representative weights include both signs of zeros, small and large
subnormals, finite exponent boundaries, high normal values, infinities,
quiet/signaling NaNs, and non-power-of-two coefficients. The directed inputs
exercise 960 half-way/even and 1,008 half-way/odd cases, 320 significand-rounding
carries, 6,304 low-limb carries, and 5,776 products using the 69th bit.
Categories overlap. Their integer construction selects challenging **inputs**;
expected results come from independent hardware arithmetic and the frozen
HIA composition.

With the live Rust oracle, all **6,000,920** bulk cases are compared against
both actual old HIA calls and Rust hardware results; another **8,940** cases
are checked separately through Python hardware arithmetic. The qualification
run passed **7 tests, zero skipped, in 1.490 seconds**. Without an explicitly
selected Rust oracle, ordinary CI executes the same bulk cases through Python
hardware arithmetic and actual old/new HIA calls. It does not skip the tests
or replace the production implementation with a host routine. Ordinary CI was
also executed: **7 tests, zero skipped, in 8.678 seconds**, with all 6,009,860
comparisons checked against Python hardware binary64 and the old HIA path.

Generator reproduction, the exact `(u64, i16) -> u64` native signature,
source-bound artifact identity, direct-machine-code claims, and the actual
import inventory are tested as well. Exhaustive coverage of all 2^64 weight
encodings or a compiler-refinement proof is not claimed.

## Measured scalar performance

`benchmark_float64_pcm16.py` compares the new native call with the unchanged
native conversion-plus-multiply composition. The independent Rust driver
calls the loaded HIA function pointers and consumes every result in a
checksum. Python records time around the complete driver call; there is no
Python call inside a timed loop. Five measured samples alternate the old/new
execution order after warmup, each containing **1,048,576 operations**.
Checksums must agree before results are recorded.

The retained observation is `hia/tests/data/float64_pcm16_benchmark.json`.
Its identities bind the exact native artifact, source and dependency inputs,
oracle artifact, and generated input bytes. Median timings from the qualified
Linux x86-64 host (AMD RYZEN AI MAX+ 395) are:

| Input family | Specialized call | Old conversion + multiply | Old/new speed ratio |
| --- | ---: | ---: | ---: |
| Synthetic audio-range coefficients | 68.02 ns/op | 152.37 ns/op | **2.24×** |
| Normal coefficients across the fast exponent range | 67.93 ns/op | 151.05 ns/op | **2.22×** |
| Zero/subnormal/high-exponent/special fallback inputs | 151.11 ns/op | 141.91 ns/op | **0.94×** |

The fallback population is about 6.5% slower in this observation, reflecting
specialization dispatch around the existing arithmetic path. The target
normal-coefficient operation is substantially faster. These are scalar
microbenchmarks with synthetic, recorded coefficient bits; they do **not**
establish a speedup for an integrated sinc pipeline, an audio duration, or a
sample-rate conversion. Integration and complete audio timing remain separate
work. Shared-host scheduling and different hardware can change these timings;
the tests do not impose a fragile wall-time pass threshold.

## Reproduction

Use new output directories and the compiler already pinned by pipecat:

```sh
python3 -I -B hia/numeric/generate_float64_pcm16.py --check
python3 -I -B hia/tools/build.py --hepta /path/to/pinned/Hepta \
  --module numeric/float64_pcm16 --kind shared \
  --output /tmp/pcm16-native --jobs 1
python3 -I -B hia/tests/build_float64_pcm16_oracle.py \
  --rustc /path/to/rustc-1.98.0 --output /tmp/pcm16-oracle
PIPECAT_HIA_BUILD_DIR=/tmp/pcm16-native \
PIPECAT_FLOAT64_PCM16_ORACLE=/tmp/pcm16-oracle/libfloat64_pcm16_oracle.so \
  python3 -B hia/tests/test_float64_pcm16_native.py --require-oracle -v
PIPECAT_HIA_BUILD_DIR=/tmp/pcm16-native \
  python3 -B hia/tests/benchmark_float64_pcm16.py \
  --oracle /tmp/pcm16-oracle/libfloat64_pcm16_oracle.so \
  --output /tmp/new-pcm16-benchmark.json
```

Ordinary discovery needs no Rust selection:

```sh
PIPECAT_HIA_BUILD_DIR=/tmp/pcm16-native \
  python3 -B -m unittest discover -s hia/tests \
  -p test_float64_pcm16_native.py -v
```

When `PIPECAT_FLOAT64_PCM16_ORACLE` is supplied, its identity must match the
current source-bound builder and oracle. A missing oracle is an explicit error
under `--require-oracle`; an invalid supplied oracle is always an error.
