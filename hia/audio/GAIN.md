# PCM gain with exact float32 multiplication semantics

`gain.hia` implements the existing `scale_audio` operation: convert each signed
PCM16 sample to float32, multiply by a finite float32 gain, round that product
to float32, clip to [-32768, 32767], then truncate toward zero. Its computation is
entirely integer HIA, including IEEE-754 significand rounding. It therefore works
with the pinned direct backend, which does not expose f32/f64 primitive values.

This is a specific PCM16 gain implementation, not a general software floating
point library. It assumes the ordinary IEEE-754 round-to-nearest, ties-to-even
behavior used by the reference path. It does not inspect the caller's floating
point rounding mode.

## Public signatures

```c
int32_t pc_scale_sample_f32_bits(int16_t sample, uint32_t factor_bits);
uint64_t pc_scale_audio_f32_bits(const void *pcm, uint64_t pcm_bytes,
                                void *output, uint64_t output_capacity,
                                uint32_t factor_bits);
```

`factor_bits` is the bit representation of a float32 value, not a fixed-point
number or an integer cast of the gain. For example, 1.0 is `0x3f800000`, 0.5 is
`0x3f000000`, and -2.0 is `0xc0000000`. A caller can obtain it by copying a float32
value's bytes into a `uint32_t`. Both signed zeroes and all finite subnormals are
accepted; all infinities and NaNs are rejected.

The scalar function returns a sample in [-32768, 32767], or `INT32_MIN` for an
invalid gain. The buffer function uses the borrowed ABI and 1 MiB range limit
described in [README.md](README.md). Its low 32-bit result is the byte count, or
`0x80000001` for incomplete PCM16, `0x80000002` for insufficient output capacity,
or `0x80000004` for a nonfinite gain. It checks the gain before PCM alignment,
matching the reference error order. All expected errors preserve every output
byte, and successful calls leave unused output capacity untouched.

## Why the integer computation matches the reference

Every PCM16 integer is represented exactly in float32. A finite normal gain can
be expressed as a 24-bit integer significand multiplied by a power of two;
subnormals use their explicit fraction with exponent -149. Multiplying the
sample's magnitude by that significand requires at most 39 bits, which fits
exactly in `u64`.

The module keeps the leading 24 significant bits of that exact product, then
rounds the discarded portion to nearest with ties to even. A carry out of the
significand is retained in the integer/exponent pair. It shifts the rounded
value to the integer scale, applies the sign-dependent saturation limit, and
applies the sign. Products small enough to need subnormal-result rounding are
strictly below one and therefore truncate to zero either way. Products above
the float32 finite range saturate to the same PCM limit as an infinite product.

Rounding before truncation matters. For sample 820 and factor bits `0x41ed12bb`,
the exact product is 24299.999504089355. Float32 multiplication rounds it to
24300, so returning 24299 would differ from the existing implementation. The
tests include this case and other positive/negative boundary examples.

## Execution tests

`GainNativeTests` in `hia/tests/test_audio_native.py` executes the compiled HIA
library and compares it against independent host IEEE-754 multiplication rounded
with Python `struct` to float32. This uses the floating point operation as the
oracle; it does not reuse the HIA integer algorithm.

Coverage includes every signed PCM16 value for 14 gain bit patterns, 100,000
seeded random sample/gain-bit pairs, every exponent at mantissa/sign boundaries,
the original half/double-gain examples, round-before-truncate cases, nonfinite
rejection, empty input, insufficient capacity, unaligned buffers, canaries and
mutation-free errors.
