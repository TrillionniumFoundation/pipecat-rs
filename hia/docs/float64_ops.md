# Native binary64 arithmetic through integer HIA

`numeric/float64_ops.hia` implements addition, subtraction, multiplication,
division, comparisons and signed/unsigned 64-bit integer conversions. A floating
value is always carried as a `u64` containing its IEEE binary64 encoding. The
compiler does not need a floating primitive, and the production module does not
call Rust, Python, C floating arithmetic, libm, LLVM or handwritten assembly.

This is a numeric building block. It does not itself replace Pipecat's complete
DSP, JSON number materialization or audio pipeline. The unchanged pinned HIA
compiler emits its machine instructions directly; the ordinary hosted build
driver and ELF linker retain their existing roles.

## Public scalar API

| Function | HIA signature | Result |
| --- | --- | --- |
| `pc_f64_add` | `(left:u64,right:u64)->u64` | Rounded sum bits |
| `pc_f64_sub` | `(left:u64,right:u64)->u64` | Rounded difference bits |
| `pc_f64_mul` | `(left:u64,right:u64)->u64` | Rounded product bits |
| `pc_f64_div` | `(left:u64,right:u64)->u64` | Rounded quotient bits |
| `pc_f64_from_u64` | `(value:u64)->u64` | Unsigned integer converted to binary64 |
| `pc_f64_from_i64` | `(value:i64)->u64` | Signed integer converted to binary64 |
| `pc_f64_to_u64` | `(bits:u64)->u64` | Truncating, saturating unsigned cast |
| `pc_f64_to_i64` | `(bits:u64)->i64` | Truncating, saturating signed cast |
| `pc_f64_compare` | `(left:u64,right:u64)->u32` | 0 less, 1 equal, 2 greater, 3 unordered |
| `pc_f64_is_finite` | `(bits:u64)->u32` | 1 finite, 0 infinity or NaN |

All 64-bit input patterns are accepted by these public functions. They have no
caller buffers, heap allocation or mutable global state. The scalar ABI uses
ordinary SysV AMD64 integer registers. For example, `0x3ff0000000000000`
represents 1.0; calling `pc_f64_from_u64(1)` creates that representation.
Passing the integer 1 to `pc_f64_add` instead supplies the minimum positive
subnormal, not 1.0.

The compiler also exports five `_f64_*` implementation helpers because its
scalar export inventory includes every scalar function. Those helpers have
internal normalization preconditions and are not the supported public API.
Dependents should declare `"dependencies":["numeric/float64_ops"]` in their ABI
sidecar and call the public functions directly.

## Arithmetic and cast contract

Arithmetic and integer-to-binary64 conversions use round-to-nearest, ties-to-even
with gradual underflow. Subnormals remain present, overflow produces a signed
infinity, and an underflowed nonzero result keeps its sign if it rounds to zero.
The results do not depend on the host floating rounding mode or its flush-to-zero
settings: the implementation performs only integer operations.

Addition of opposite finite equal magnitudes yields positive zero.
`-0 + -0` yields negative zero, while `+0 + -0` yields positive zero.
Subtraction applies the same rule after flipping the second sign. Multiplication
and division use the XOR of the input signs, including zero and infinity results.
Finite nonzero divided by signed zero yields the appropriately signed infinity.

Every arithmetic NaN result is the positive quiet NaN
`0x7ff8000000000000`. This covers any quiet or signaling NaN input, opposite
infinities added together, zero times infinity, zero divided by zero and infinity
divided by infinity. No NaN sign/payload propagation or signaling exception is
promised. Rust itself does not promise a single portable result NaN payload or
sign; see its [f64 NaN discussion](https://doc.rust-lang.org/std/primitive.f64.html).
Tests preserve the raw Rust oracle result and apply this explicit policy only to
arithmetic results.

The integer casts follow Rust's [numeric cast contract](https://doc.rust-lang.org/reference/expressions/operator-expr.html#numeric-cast):
binary64-to-integer truncates toward zero, saturates at the target bounds, and
maps every NaN to zero. Negative values cast to `u64` become zero. Unsigned
overflow and positive infinity become `u64::MAX`; signed overflow saturates at
`i64::MIN` or `i64::MAX`. Signed zero casts to integer zero. Integer conversion
uses nearest-even and handles `i64::MIN` without overflowing a signed negation.

Comparison treats both signed zeros as equal and returns unordered if either
input is NaN. Otherwise it preserves the numeric ordering, including infinities.

Floating exception flags, exception traps, selectable rounding modes, fused
multiply-add, binary32, decimal formatting, transcendental functions and
floating environment management are outside this module. In particular, an
integer implementation of invalid arithmetic produces the specified NaN but
does not raise an x86 floating exception flag.

## Integer implementation and bounded work

Finite inputs are decoded into a normalized 53-bit significand and an unbiased
exponent. A subnormal takes at most 52 normalization shifts. The shared rounder
keeps three guard/round/sticky bits, combines discarded bits with a sticky OR,
rounds once at the destination precision, and handles the normal/subnormal
boundary and overflow.

Addition aligns the smaller magnitude with a sticky right shift and adds or
subtracts the significands. Exact cancellation is handled before packing.
Subtraction reuses addition with a flipped sign. Alignment distance one or less
does not discard significant bits; larger-distance cancellation can require at
most one normalization shift. This keeps the retained guard information
sufficient for nearest-even rounding.

Multiplication computes the exact 106-bit product using two 32-bit limbs per
significand. A separately detected low-limb carry completes the high half. It
then retains the high bits and jams the entire discarded remainder before the
single rounding step. No native 128-bit arithmetic is required.

Division normalizes the ratio into [1,2), computes 55 fractional quotient bits
with restoring integer division, and jams any final nonzero remainder. The loop
always takes 55 iterations for ordinary finite nonzero operands. Integer
conversions find the leading bit in at most 63 shifts; the inverse conversions
inspect the exponent and shift or saturate directly.

All public inputs follow bounded loops and bounded shifts. Inputs which would
require a 64-bit-or-greater shift use the explicit sticky shift path. The
generated object imports only `abort`, the compiler's checked-operation trap
hook; no allocator or math symbol is imported. The public input paths are
qualified to avoid triggering that hook. This is implementation reasoning and
native differential evidence, not a machine-checked proof of the compiler.

## Independent qualification

The checked-in Rust source `hia/tests/float64_ops_oracle.rs` performs ordinary
scalar `f64` operations on raw bits and ordinary Rust numeric casts. It is a
test-only shared library. Its builder pins Rust release 1.98.0, records the
compiler binary hash and verbose version, binds both source and builder hashes,
and records the resulting library hash. The oracle checks that x86 MXCSR has
nearest-even rounding with FTZ and DAZ disabled before comparison.

`hia/tests/data/float64_ops_oracle.json` contains 8,554 independently observed
Rust results. It retains both raw oracle bits and the canonical-NaN policy
result. Normal CI verifies fixture hashes, the exact deterministic input
generator, Rust provenance, and every recorded output; it never regenerates
the fixture during a test. Integer outputs are never passed through NaN
canonicalization.

The eight mandatory native tests execute 960,571 public calls, including:

- Pinned Rust controls, a complete special-value matrix and explicit signed-zero
  and signaling/quiet NaN cases.
- Every finite encoded exponent, both signs, and representative low/high
  significands, with multiplication/division scaling and cancellation.
- 100,000 deterministic random finite input pairs across add/sub/mul/div and
  comparison.
- More than 65,536 integer and raw-bit conversion inputs, power-of-two and
  saturation thresholds, and ties around 2^53.
- Directed alignment gaps, sticky remainders, half-way results, underflow and
  overflow boundaries.
- Exact rational arithmetic controls independent of the HIA guard-bit
  implementation, rounded through the host binary64 conversion.
- Source-bound scalar signatures and the actual native artifact/import claims.

Normal CI also compares against the host's scalar binary64 arithmetic and checks
its rounding/subnormal environment through directed probes. A qualification run
with `--require-oracle` adds an actual Rust comparison for every one of the
960,571 calls. An absent or mismatched live oracle is an explicit error in that
mode. The default CI mode needs Python, the pinned HIA compiler and the existing
linker; it does not silently skip a required test when Rust is absent.

These tests passed on Linux x86-64 with the pinned compiler. They exercise the
emitted object loaded through the common source-bound native loader, not a
Python reimplementation of production arithmetic. Exhaustive coverage of every
pair of 64-bit encodings and a whole-language correctness proof are not claimed.

## Rebuild and execute

From the repository root, use a new disposable directory for the build:

```sh
python3 -I -B hia/tools/build.py \
  --hepta /path/to/pinned/Hepta \
  --module numeric/float64_ops \
  --output /tmp/pipecat-float64-build --jobs 1

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-float64-build \
  python3 -B hia/tests/test_float64_ops_native.py -v
```

To rebuild the independent oracle, provide the pinned Rust 1.98.0 compiler.
This is a validation dependency and is not linked to the production HIA module.

```sh
python3 -I -B hia/tests/build_float64_ops_oracle.py \
  --rustc /path/to/rustc-1.98.0 \
  --output /tmp/pipecat-float64-oracle

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-float64-build \
PIPECAT_FLOAT64_ORACLE=/tmp/pipecat-float64-oracle/libfloat64_ops_oracle.so \
PIPECAT_FLOAT64_REPORT=/tmp/pipecat-float64-live.json \
  python3 -B hia/tests/test_float64_ops_native.py --require-oracle -v
```

The builder accepts `--golden PATH` only as an explicit fixture regeneration
operation after a successful real oracle build. Review that diff and its
provenance separately. Ordinary test execution never writes controls.

The initial qualified direct HIA shared object has SHA-256
`232d614112bf28a22192f8af836f7194db8f789b13c18360be012e25a92966ab`.
The build receipt binds the actual compiler, source, ABI, emitted object, linked
library and import inventory; test execution reports bind the same source and
library. A changed module must be rebuilt and requalified rather than loaded
using that historical receipt.

