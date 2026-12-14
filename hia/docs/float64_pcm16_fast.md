# Compact exact PCM16 multiplication

`numeric/float64_pcm16_fast.hia` exports
`pc_f64_mul_i16_fast(weight_bits: u64, sample: i16) -> u64`. It preserves the
complete contract of the frozen `pc_f64_mul_i16`: binary64 multiplication
with the exactly representable integer sample, nearest-even rounding, signed
zeros, subnormals, overflow, infinities and canonical positive quiet NaN.
This is an exact arithmetic rewrite, not a reduced-precision audio profile.

The module adds one HIA function and depends on `numeric/float64_pcm16`.
Neither that module nor `numeric/float64_ops` is modified. The hot normal
path retains the same exact 69-bit product construction as its predecessor,
while eliminating repeated forwarding of unused SSA block parameters and
replacing four branch/merge normalization stages with conditional shifts.
The qualified native frame is 1280 bytes, versus 3952 bytes for the unchanged
previous specialized function. Frame size alone is not a timing result.

## Full-domain boundary

For a zero sample and a finite normal coefficient, the result is the
coefficient's signed zero. Other zero-sample cases call the previous helper,
preserving its zero/subnormal/infinity/NaN behavior.

For a nonzero sample, encoded coefficient exponents 1 through 2030 use the
compact integer path. All other coefficient encodings call the unchanged
`pc_f64_mul_i16`. The guard is the previous specialization's guard; it is not
an approximation or an assertion that exceptional inputs cannot occur.
Every raw u64 coefficient and every i16 sample remains accepted.

## Exact product and rounding

Let `M = 2^52 + fraction` be the coefficient significand and
`n = abs(sample)`. Widening the i16 before taking its magnitude handles
`-32768` exactly. The result sign is the coefficient sign XOR the sample sign.

Four conditional right shifts, by 8, 4, 2 and 1, compute
`k = floor(log2(n))`. The exact normalized integer
`N = n << (15-k)` lies between 32768 and 65535. Thus `M*N` can require
69 bits. Split `M` into 32-bit low and high limbs:

```text
p0 = (M & 0xffffffff) * N
p1 = (M >> 32) * N
lo = p0 + (p1 << 32) modulo 2^64
hi = (p1 >> 32) + carry(lo < p0)
```

Both partial products fit u64. The explicit low-limb carry reconstructs the
full product, including its 69th bit. The result is shifted right by 15 or 16,
according to its top bit, to retain 53 significand bits. All discarded bits
are preserved in the remainder for an exact comparison with the halfway
point. The significand is incremented only above halfway, or exactly halfway
with an odd retained significand. A rounding carry shifts once and increments
the exponent.

The encoded exponent is adjusted by the product shift minus `15-k`.
Under the guarded coefficient range, multiplying by a nonzero integer cannot
underflow; the upper exponent bound retains the previous helper's normal
result range. Sign, exponent and the low 52 significand bits are encoded
directly. There is no generic integer-to-float conversion or generic floating
multiply call in this normal path; those were already absent in the previous
specialization. This change removes control-flow and parameter-copy overhead
around the same exact integer arithmetic.

All variable shift amounts are explicitly bounded: normalization uses
0/8/4/2/1, sample scaling uses 0–15, product rounding uses 15 or 16, and the
cross-limb shift uses 48 or 49. Production arithmetic is integer-based and
does not depend on the hardware floating rounding mode.

## Independent qualification

The new test-only Rust oracle calls all three native HIA paths for each case:
the compact function, the previous specialized function, and the frozen
`pc_f64_mul(weight, pc_f64_from_i64(sample))` composition. It separately
computes hardware binary64 multiplication. Raw hardware NaN bits remain in
mismatch reports; comparison canonicalizes them to the established HIA NaN
contract. The source-bound builder pins Rust 1.98.0 and binds source, builder,
compiler and artifact hashes. This oracle is independent scalar arithmetic,
not original Pipecat source, and is never linked into production.

The gate passed **7/7 tests, zero skips, in 1.951 seconds**.
All **6,009,860** results were bit-identical to both frozen HIA reference
paths. **6,000,920** cases also matched fresh Rust hardware results; **8,940**
additional controls matched Python hardware binary64.

| Qualification group | Cases |
| --- | ---: |
| All 65,536 PCM16 bit patterns for 88 representative weights | 5,767,168 |
| All encoded exponents, both signs and selected significands/samples | 98,304 |
| Deterministic raw-bit random coefficients and PCM16 samples | 100,000 |
| Directed rounding, normalization and split-product carries | 23,160 |
| Zero sample across all exponents, signs and three significands | 12,288 |
| Additional Python hardware controls | 8,940 |

Directed coverage includes 960 halfway/even and 1,008 halfway/odd cases,
320 rounding carries, 6,304 low-limb carries and 5,776 products reaching the
69th bit; these categories overlap. The unchanged
`float64_pcm16_cases.py` selects inputs, while the actual native/hardware
paths supply results. Tests also check the scalar ABI, native emission claims,
source identity, report canaries and unchanged input arrays.

MXCSR and directed probes reject hardware-oracle environments using altered
rounding, FTZ/DAZ or unmasked exceptions. Without the optional Rust oracle,
ordinary discovery still executes the same comparisons using Python hardware
and both frozen HIA paths. Exhaustive enumeration of all 2^64 coefficients
or a compiler-refinement proof is not claimed.

## Measurement

`hia/tests/benchmark_float64_pcm16_fast.py` uses an exclusive
`flock` on the supplied shared timing lock. Each workload has five
previous/new native-call pairs with alternating order and identical
test-only Rust loop/checksum transport. The old comparator is the existing
specialized `pc_f64_mul_i16`, not the slower generic composition.

Three workloads reuse the frozen synthetic audio, wide-normal and fallback
corpora. Two more use coefficients generated by a source-bound native sinc
bank and the exact phase/offset/channel sample indices from a steady segment
of the deterministic PCM signal used in streaming measurements. They contain
67,194 products for 44.1 kHz → 48 kHz stereo and 65,440 products for
48 kHz → 8 kHz stereo. Corpus extraction is test-only; the host does not
generate production weights or PCM.

Native bank creation, corpus preparation, allocation and correctness checks
are outside the timed scalar loop. Driver/checksum overhead remains included.
These measurements identify the cost of the multiply operation on actual
streaming operands; they do not measure the surrounding ring access,
accumulation, normalization or complete process-call latency. An integrated
streaming gate and paired eight-configuration benchmark remain required.

### Recorded locked observations

The ai395 measurement ran from 2026-12-14T13:41:15.756893+00:00 to
2026-12-14T13:41:17.700759+00:00, holding the shared exclusive timing lock after the
repository-wide regression released it. Host: AMD RYZEN AI MAX+ 395,
32 logical CPUs, Linux 7.0.0-38, glibc 2.43, Python 3.14.4.

| Corpus | Previous specialized ns/call | Compact ns/call | Median speedup |
| --- | ---: | ---: | ---: |
| audio | 68.869 | 19.624 | 3.509x |
| wide_normal | 68.955 | 19.650 | 3.509x |
| fallback | 152.017 | 157.430 | 0.966x |
| native_phase_44100_48000 | 74.206 | 24.968 | 2.972x |
| native_phase_48000_8000 | 74.175 | 24.900 | 2.979x |

All measured checksums agree. The fallback family is about 3.6% slower in this
observation because it enters the compact wrapper before delegating to the
previous helper. No universal input-class speedup is claimed.

The two native-phase corpora make the remaining sample-level cost concrete.
Each represents 10 ms of stereo output from a steady segment. Multiplying the
paired per-call time difference by their product counts gives approximately
3.309 ms and 3.225 ms of potential operation-level savings, respectively.
This is an estimate from a native-call microbenchmark; the driver, cache
behavior and surrounding stream kernel differ from a complete process call.
It is not counted as closing either streaming deadline. Actual integration
must retain state/work/PCM parity and be measured separately.

The detailed JSON stores each pair, wall/process CPU times, corpus hashes,
coefficient-bank identities, input-class counts, native/oracle hashes and the
held timing-lock path:
`hia/tests/data/float64_pcm16_fast_benchmark_ai395.json`.

| Qualified artifact | SHA-256 |
| --- | --- |
| HIA source | `c76443b57733e51e83d4dfe4ffac63c7862bb2a1b1fed54ccb4c2516ae7afa01` |
| ABI | `ed42db1572bcaf5d0c6070bc3b88632a91ac6ad43c1a4302126c46367f6df24d` |
| Assembled source | `37675b15cfdac097c2fa18f992d079a93a957492b58e893f3672da632cbe0884` |
| Native shared library | `e6adc59b0d250e92ce49c0d8b9b4e21ff79e45056ea3d0e1900a2cc5ca9ce1e0` |
| Fresh Rust scalar oracle | `09abe4eb12cb3bdb3f89202fc66c2fe4607290e64917c58e636351e76ecbf804` |
| Locked benchmark JSON | `0b544ade6e50f84ccdf93a349ecb4c18e0ff2eea829600ff436379211c792d22` |

Reproduction uses a fresh native build of `numeric/float64_pcm16_fast` and
a fresh `build_float64_pcm16_fast_oracle.py` artifact:

```text
PIPECAT_HIA_BUILD_DIR=NATIVE_TREE PIPECAT_FLOAT64_PCM16_FAST_ORACLE=ORACLE_SO python3 -B hia/tests/test_float64_pcm16_fast_native.py --require-oracle -v
python3 -B hia/tests/benchmark_float64_pcm16_fast.py --build NATIVE_TREE --oracle ORACLE_SO --baseline-build PREVIOUS_PREPARED_TREE --timing-lock SHARED_TIMING_LOCK --output OBSERVATIONS.json
```

The prepared baseline and source snapshot are the frozen pre-fast-add version
supported by `sinc_prepared_baseline.py`; they supply actual native coefficients
for the test corpora. The multiplication comparator is the current unchanged
`pc_f64_mul_i16` loaded with the new scalar module.
