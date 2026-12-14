# Exact native binary64 addition fast path

`numeric/float64_accum.hia` exports
`pc_f64_add_fast(left_bits: u64, right_bits: u64) -> u64`.
It has the same complete input/output contract as the frozen
`numeric/float64_ops` function `pc_f64_add`, including signed zeros,
subnormal results, infinities and canonical positive quiet NaN
`0x7ff8000000000000`. Inputs and output are binary64 bit patterns.

The implementation adds one HIA function and depends on
`numeric/float64_ops`. It does not modify that module. Production arithmetic
uses integer operations and a native Core call to the existing helper for the
cases described below. There is no host arithmetic, approximate audio-only
profile, Rust production dependency, or change to the rounding contract.

## Exact short path and fallback boundary

The entry guard sends either nonfinite operand, or either nonzero subnormal
operand, to `pc_f64_add`. Finite normal/zero inputs continue into the short path.
Zero handling preserves the nonzero operand; two zero operands produce
negative zero only if both inputs are negative zero.

Nonzero normal operands are ordered by absolute magnitude. Their implicit
leading bits are restored and their 53-bit significands are shifted left by
three guard/round/sticky positions. The smaller significand is right-shifted by
the biased-exponent difference, with any discarded nonzero bits jammed into
bit zero. A distance of at least 64 produces the sticky value 1 because the
smaller operand is nonzero.

The signs select addition or magnitude subtraction. Exact cancellation returns
positive zero. The result sign is the sign of the larger magnitude. Addition
can require at most one right normalization shift; it preserves a discarded
bit with the same jam operation.

A nonzero result below bit 55 is left-normalized by six conditional shifts:
32, 16, 8, 4, 2 and 1. The corresponding comparison thresholds are
`2^24, 2^40, 2^48, 2^52, 2^54, 2^55`. Each selected shift is subtracted
from the biased exponent. This computes the same total left shift as the old
helper's one-bit loop, without passing its unused state through every
iteration. A result that already reaches bit 55 skips these six stages.

If the normalized biased exponent is at most zero, the function delegates
the original operands to `pc_f64_add`. This preserves its complete subnormal,
underflow, boundary-rounding and signed-zero behavior. No truncated normal
encoding is returned at this boundary.

For the remaining normal range, rounding uses the low three bits:
increment the retained significand when the residue exceeds four, or when it
equals four and the retained significand is odd. A rounding carry shifts
once and increases the exponent. An exponent of at least 2047 returns the
appropriately signed infinity. Other results encode the sign, exponent and
low 52 fraction bits directly.

There are no helper calls on the normal/zero short path. The only arithmetic
helper call is the explicit fallback to the unchanged Core function.
That dependency is distinct from a compiler backend/code-generation fallback;
the native emission receipt reports no such code-generation fallback.

## Equivalence argument and its limits

The guarded special/subnormal inputs use exactly the frozen function. Zero
handling matches its signed-zero cases. For the remaining normal operands,
the absolute ordering, extended significands, exponent alignment with jam,
sign selection and addition/subtraction are the same operations as the old
implementation.

Before normalization, each extended normal significand is below `2^56`;
their sum is below `2^57`. Therefore the old packer's right-normalization loop
needs at most one iteration for this input domain. The six conditional left
shifts place any nonzero value below `2^56` at bit 55 with the same exponent
adjustment as successive one-bit shifts. The result-underflow branch delegates
before encoding. The remaining nearest-even rounding, rounding carry and
overflow rules are the frozen packer's rules.

The function accepts every pair of raw 64-bit input words. Its exactness
argument is structural; the executable qualification below is a finite set of
comparisons, not an exhaustive enumeration of all `2^128` input pairs or a
machine-checked proof of the compiler.

Production code is integer-based and does not depend on the host floating
rounding mode. Hardware test oracles require nearest-even rounding, gradual
underflow and masked floating-point exceptions; the test driver checks MXCSR
and directed rounding/subnormal probes before the qualification run.

## Executable qualification

`hia/tests/test_float64_accum_native.py` checks every result against the
unchanged native `pc_f64_add` and hardware binary64 addition. The optional fresh
Rust oracle drives native function pointers in batches; without it the tests
still compare against Python hardware binary64. The actual qualification run
supplied `PIPECAT_FLOAT64_ACCUM_ORACLE` and required it explicitly.

The independent Rust oracle is intentionally labelled
`original_pipecat_source: false`: it tests scalar IEEE arithmetic and is not
presented as original Pipecat source. The builder binds its source, builder,
Rust 1.98.0 compiler and artifact hashes. Raw hardware NaN payloads are retained
in mismatch reports; comparisons canonicalize them to the established HIA NaN
contract. Neither the oracle nor its native-call benchmark driver is a
production dependency.

The completed live gate passed **7/7 tests, zero skips, in 1.490 seconds**:

| Qualification group | Comparisons |
| --- | ---: |
| Special values, including signed zeros and NaN payload/sign cases | 2,116 |
| Every encoded exponent, 0 through 2047 | 294,912 |
| Alignment distances and guard/round/sticky boundaries | 1,403,720 |
| Cancellation across all normal exponents and normalization depths | 458,288 |
| Half-ULP ties, rounding carries and overflow | 245,400 |
| Directed underflow and subnormal boundaries | 19,448 |
| Raw, nearby-exponent and near-cancellation random pairs | 750,000 |
| Audio accumulation terms across 256 sequences | 167,744 |
| Additional Python hardware random controls | 16,384 |

All **3,358,012** comparisons against the frozen HIA helper were bit-exact.
The run performed **3,341,628** Rust hardware comparisons and **184,128**
Python hardware comparisons; the latter includes the audio sequences and the
additional controls, so these hardware totals overlap. No mismatch was
observed.

The tests cover both operand orders, both signs, all 2048 exponent encodings,
all six normalization stages, near-total cancellation, half-ULP even/odd ties,
rounding carry into the next exponent, maximum finite overflow, nonzero
subnormal inputs, normal-input differences that become subnormal, and zero
sign behavior. Source-bound native receipts verify the exact compiled inputs
and direct machine-code emission.

Reproduction:

```text
python3 -B hia/tests/build_float64_accum_oracle.py --rustc PINNED_RUSTC --output NEW_ORACLE_DIRECTORY
PIPECAT_HIA_BUILD_DIR=NATIVE_TREE PIPECAT_FLOAT64_ACCUM_ORACLE=ORACLE_SO python3 -B hia/tests/test_float64_accum_native.py --require-oracle -v
```

## Scalar measurement and integration boundary

`hia/tests/benchmark_float64_accum.py` measures four operand families:
audio-range accumulation operands, normal exponent combinations, near-total
cancellation, and inputs/results requiring the old helper. A test-only Rust
loop calls the actual native HIA function pointers and uses identical checksum
transport for both implementations. Five old/fast pairs alternate execution
order; every trial performs 4096 pairs times 64 rounds, or 262,144 native calls.
Allocation and pre-validation are outside the timed interval. Driver overhead
remains included in the per-call estimate.

Scalar speedup does not establish a streaming speedup or close an audio
deadline. Connecting this helper to a prepared sinc kernel requires complete
state/work/PCM comparison against the previous native implementation and
original Rust, followed by the same eight small-chunk streaming measurements.
Those integration observations are maintained separately.

### Recorded scalar observations

The ai395 run used AMD RYZEN AI MAX+ 395, 32 logical CPUs, Linux 7.0.0-38,
glibc 2.43 and Python 3.14.4. The complete paired observations are in
`hia/tests/data/float64_accum_benchmark_ai395.json`.

| Operand family | Previous median ns/call | Fast median ns/call | Median speedup |
| --- | ---: | ---: | ---: |
| audio_operands | 81.974 | 31.097 | 2.636x |
| normal_exponents | 77.488 | 27.740 | 2.793x |
| near_cancellation | 192.302 | 35.977 | 5.345x |
| fallback_inputs_or_results | 79.004 | 90.897 | 0.869x |

All paired checksums match. The fallback family is slower because it executes
the new admission/normalization guards before calling the original helper.
The API preserves full-domain semantics; it does not promise a speedup on every
input class. These scalar measurements include the common driver loop and
checksum cost. They make no end-to-end audio real-time claim.

| Qualified artifact | SHA-256 |
| --- | --- |
| HIA source | `4fad4a02e1b89c8fedeb76a9691a747ec14d6811ba18f584ed9c5b44ddfc69fa` |
| ABI | `138ef16a62adfa53941c6469fcebec1ca7298c44790296b1236107b49793cd35` |
| Assembled source | `7e12b2c0612f5cb7c28261dc5a816b9fc7838f0569fe19b81cc8e60f5c9d236c` |
| Native shared library | `c39dfa9da2820277a1b94aec18685e0775546363c0ad8b616ba7b2a02b0ef30a` |
| Fresh Rust scalar oracle | `92d984c9bffd5af56228588dc3743bf8e3ff77be4d6d091d52827ec1b1dc09a9` |
| Scalar benchmark JSON | `3835557afff7f93342672527c814fc53a9ae0c4dd8406c7c14205dffefe4c816` |
