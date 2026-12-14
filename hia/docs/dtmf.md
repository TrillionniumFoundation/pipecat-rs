# Native DTMF keypad and tone synthesis

`audio/dtmf.hia` implements the keypad parsing, frequency mapping and explicit
`generate_dtmf` synthesis boundary in
`rust/crates/pipecat-audio/src/dtmf.rs`. The production path performs integer
HIA binary64 arithmetic, bounded sine reduction, polynomial evaluation and PCM
rounding. It does not call a host oscillator, Rust, Python, libm or a host PCM
generator.

Dependencies are `audio/sinc_math` (and its `numeric/float64_ops` dependency)
and `protocol/utf8`. Existing reduced sine/cosine polynomials and the PCM
rounder are reused. The narrow `pc_sinc_sin` input range is not used for DTMF
phases: DTMF has its own admitted wide-phase reducer.

This replaces the described bounded synthesis component. The original
`load_dtmf_audio` operation, its bundled 500 ms WAV resources and resampling
integration are separate. Synthesized tones are not claimed to be byte-identical
to those recorded resources, and processor event/frame integration remains
outside this module.

## Keypad representation

Keys are uint32 ordinals in the exact original `KeypadEntry::ALL` order.

| Ordinal | Character | Low Hz | High Hz |
|---:|:---:|---:|---:|
| 0 | 1 | 697 | 1209 |
| 1 | 2 | 697 | 1336 |
| 2 | 3 | 697 | 1477 |
| 3 | 4 | 770 | 1209 |
| 4 | 5 | 770 | 1336 |
| 5 | 6 | 770 | 1477 |
| 6 | 7 | 852 | 1209 |
| 7 | 8 | 852 | 1336 |
| 8 | 9 | 852 | 1477 |
| 9 | 0 | 941 | 1336 |
| 10 | # | 941 | 1477 |
| 11 | * | 941 | 1209 |

Character parsing accepts the twelve ASCII characters only. The uint32 character
interface accepts a Unicode scalar representation; other characters and invalid
scalar encodings return the key error. UTF-8 string parsing first validates its
foreign representation, then distinguishes an empty/multiple-character string
from an unsupported single character, as the original `FromStr` does. It does
not trim whitespace or normalize text. Invalid UTF-8 is a foreign-input error:
the original Rust `&str` interface cannot represent that case.

## Synthesis behavior and admission order

A successful call produces mono PCM16 little-endian bytes, with a rectangular
envelope and equal-amplitude low/high sinusoids. The sample count is

`floor(uint64(sample_rate) * uint64(duration_ms) / 1000)`.

The rate and duration retain their full uint32 input ranges. With a valid key,
admission follows the original order:

1. The sample rate must be nonzero.
2. Amplitude must be a finite binary64 value in [0,1], including negative zero.
3. The rate must be strictly greater than twice the selected high frequency.
4. The required output length must fit this module's 1 MiB synthesis profile.
5. The supplied output must have enough capacity.

Invalid ordinals are rejected before those steps because a Rust enum argument
already satisfies that representation requirement. Zero duration and zero
amplitude still undergo the original rate, amplitude and Nyquist checks.
Accepted positive/negative zero amplitude emits zeros without running the
oscillator. A valid zero duration succeeds with zero output capacity.

Each nonzero-amplitude sample preserves the original sequence of binary64
operations: index divided by rate; TAU multiplied by frequency, then by time;
the two sine results added; amplitude and 32767 multiplied in order; and
division by two. The result rounds half away from zero and saturates to i16
through the existing native PCM rounder. HIA binary64 operations use the
integer implementation's nearest-even arithmetic and do not depend on the
host floating environment.

The size query preserves the original uint64 count calculation without
allocating. A uint32 rate times uint32 duration fits uint64; division by 1000
before multiplication by two keeps the byte count in range on this 64-bit
profile. The query can report a requirement above 1 MiB, while synthesis
refuses that requirement before writing.

## Bounded trigonometry and numerical contract

At most 524288 samples fit in the output profile. Nyquist admission gives
`high / rate < 1/2`, so an ideal phase is less than
`pi * 524287`, approximately 1647096.189 radians. The separate
`pc_dtmf_sin` helper admits absolute phases through 1647097.0 radians, leaving
a margin over that bound for the finite binary64 phase calculation.

The reducer selects the nearest multiple of pi/2 and subtracts split high and
tail constants, then evaluates the existing reduced polynomial in the selected
quadrant. The admitted phase interval keeps the integer quadrant count below
2^20. The high pi/2 segment has 33 significant bits, so its product with that
integer fits the 53-bit binary64 significand. This prevents the large-product
rounding problem that would arise from simply subtracting a full pi/2
constant at these phases. The small tail product and final reduced subtraction
retain ordinary binary64 rounding.

The public helper returns binary64 result bits. Signed zero is preserved.
Outside the admitted phase interval, or for NaN/infinity, it returns canonical
quiet NaN `0x7ff8000000000000`. It is a bounded DTMF support function, not a
general-purpose replacement for all libm sine inputs.

Qualification requires generated PCM to differ from the original Rust result
by at most **1 PCM16 least significant bit per sample**. Near half-integer PCM
rounding boundaries, different last bits in the sine approximation can change
the rounded sample by one. Bit-for-bit libm equivalence is not claimed.
The phase-range argument and differential tests support this bounded profile;
they are not a formal proof over every input or a promise of identical results
for every platform's libm implementation.

## ABI

Scalar functions use the ordinary integer ABI:

| Export | Parameters | Success result |
|---|---|---|
| `pc_dtmf_parse_char` | character u32 | Key ordinal 0–11 |
| `pc_dtmf_as_char` | key u32 | ASCII code point |
| `pc_dtmf_low_frequency` | key u32 | Low frequency in Hz |
| `pc_dtmf_high_frequency` | key u32 | High frequency in Hz |
| `pc_dtmf_sin` | phase bits u64 | Binary64 sine bits in the admitted range |

The borrowed exports are:

| Export | Logical parameters | Success result |
|---|---|---|
| `pc_dtmf_parse` | text readbuf | Key ordinal 0–11 |
| `pc_dtmf_generated_bytes` | key u32, rate u32, duration_ms u32, amplitude bits u64, info mutbuf | 0; writes uint64 required bytes |
| `pc_dtmf_generate` | key u32, rate u32, duration_ms u32, amplitude bits u64, output mutbuf | Number of PCM bytes written |

The size-query result occupies the first eight info bytes in little-endian
order. No output contains a terminator. Unused output capacity is preserved.

Each logical readbuf/mutbuf expands to a pointer and uint64 byte length.
Borrowed functions return a uint64: foreign-buffer ABI status in high32,
Core result in low32. Check high32 first.

| ABI status | Meaning |
|---:|---|
| 0 | HIA function ran |
| 1 | A borrowed extent exceeds 1 MiB |
| 2 | A nonempty extent has a null pointer |
| 3 | Pointer plus length overflows |
| 4 | Mutable overlap, for wrappers having multiple extents |

These exports each have one borrowed argument, so overlap status has no
additional multi-argument case here. The caller supplies a live allocation;
numeric pointer validation does not establish allocation provenance. Unaligned
output and input bytes are supported. No buffer is retained between calls.

| Core error | Meaning |
|---:|---|
| `0x80000001` | Invalid key ordinal or unsupported character |
| `0x80000002` | Insufficient output/info capacity |
| `0x80000003` | Zero sample rate |
| `0x80000004` | Nonfinite or out-of-range amplitude |
| `0x80000005` | Sample rate does not strictly exceed twice the high frequency |
| `0x80000006` | Required synthesis output exceeds 1 MiB |
| `0x80000007` | Parsed UTF-8 string does not contain exactly one character |
| `0x80000008` | Invalid UTF-8 representation |

Every rejection leaves the complete output unchanged. All admission and
capacity checks occur before the first store. Successful synthesis preserves
output bytes beyond its returned count. No heap allocation occurs in HIA.

## Original-source qualification

`tests/build_dtmf_oracle.py` copies the complete original
`dtmf.rs`, `pcm.rs`, `stream.rs`, `resample.rs`, `wav.rs` and all
twelve original DTMF WAV assets byte for byte into a test-only Rust build.
A small AudioError type shell replaces only the derive dependency, and a C
adapter exposes original keypad methods and `generate_dtmf`. The original
function bodies are unchanged. Included assets allow the complete original
module to compile; their presence does not implement HIA asset loading.

The adapter applies the documented buffer-capacity/profile boundary around
the original allocation-returning API. Original zero-duration synthesis
performs semantic admission for size queries and for outputs outside the
bounded profile, avoiding unbounded test allocations. Every admitted PCM
reference is produced by the actual original `generate_dtmf`, not a translated
oracle algorithm.

The oracle receipt binds all original source/asset hashes, the copied files,
bridge, builder, compiler binary/version, platform and resulting shared object.
The pinned test compiler is `rustc 1.98.0 (88d9e12ae 2026-08-18)`.
Rust and its libm are test dependencies only.

`tests/data/dtmf_original.json` retains **184 original Rust cases with
54864 PCM samples**. Normal CI requires and replays those controls, including
all twelve 500 ms tones, rates immediately above Nyquist, varied rates and
amplitudes, and 144 cases selected near PCM half-integer rounding boundaries.
Inputs for the boundary cases use an independent high-precision Decimal
calculation; their expected PCM still comes exclusively from original Rust.

The nine native tests also cover every byte/selected Unicode character,
malformed UTF-8, original error order, zero-duration behavior, exact capacities,
canaries, arbitrary/unusual rates, positive and negative zero, subnormal
amplitudes, nonfinite values, thousands of wide sine phases, full 1 MiB output,
near-maximum phase at low sample rates, overflow-sized requirements and an
independent Fourier check for both standard tone components.

The live original qualification run passed **9/9 tests, zero skips**, with
**3668 paired original calls** and **1805833 PCM sample comparisons** across
live, retained and independent controls. The maximum observed PCM difference
was **1 LSB**. Direct native generation of an ordinary 8 kHz, 500 ms tone was
also checked byte-for-byte against original Rust.

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_dtmf_native.py

python3 -B hia/tests/build_dtmf_oracle.py \
  --rustc /path/to/rustc-1.98.0 --output /tmp/pipecat-dtmf-original

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
PIPECAT_DTMF_ORACLE=/tmp/pipecat-dtmf-original/libdtmf_oracle.so \
  python3 -B hia/tests/test_dtmf_native.py
```

The default path uses retained Rust PCM and independent standard-library math
controls; it does not silently skip tests when a live Rust oracle is absent.
Regenerate observations only as an explicit reviewable fixture operation:

```sh
python3 -B hia/tests/generate_dtmf_original.py \
  --oracle /tmp/pipecat-dtmf-original/libdtmf_oracle.so \
  --output /tmp/dtmf_original.json
```
