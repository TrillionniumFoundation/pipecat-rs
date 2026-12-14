# Native integer binary64 square root

`pc_f64_sqrt(value_bits: u64) -> u64` uses the scalar integer ABI for complete
IEEE 754 binary64 input/output encodings. It has no buffers, allocation or host
math calls. Positive finite results round to nearest-even. Positive infinity
and both signed zeros are preserved. Negative nonzero values and NaNs become
quiet NaN `0x7ff8000000000000`; NaN payload/sign and floating exception flags
are not preserved.

## Integer algorithm

Normalize to `s * 2^(e - 52)`. For odd e, double s and decrease e. Form the
at-most-108-bit `N = s << 54` in two u64 words. Fifty-four restoring steps
consume two radicand bits each, maintaining an exact root and remainder for
the consumed prefix. The next trial is `4*root + 1`; successful subtraction
appends one root bit, otherwise append zero. Trial and remainder fit in u64.

The resulting `floor(sqrt(N))` has one guard bit. A nonzero remainder supplies
sticky information. Guard, sticky and retained low bit implement nearest-even;
a significand carry adjusts the halved exponent. Every nonzero binary64 input
has a normal square root. This mathematical construction is not a
machine-checked proof of the compiler or every instruction execution.

## Qualification

Six tests passed with **117,264** bitwise comparisons against independent
Python hardware math and freshly compiled Rust 1.98.0 `f64::sqrt`. Coverage
includes every exponent with seven mantissa patterns and both signs, dense
subnormal ranges, arbitrary seeded bits, special values and square boundaries.

Exact rational checks additionally verify that squared midpoints of selected
output rounding cells bracket the input, with nearest-even at equality.
Tests also probe inputs around squares of adjacent-output midpoints. The
optional Rust oracle requires nearest-even hardware with FTZ/DAZ disabled.

```sh
python3 -B hia/numeric/generate_float64_sqrt.py --check
python3 -B hia/tests/build_sqrt_oracle.py --rustc /path/to/rustc-1.98.0 --output /tmp/new-sqrt-original
PIPECAT_HEPTA_ROOT=/path/to/pinned-Hepta PIPECAT_SQRT_ORACLE=/tmp/new-sqrt-original/libsqrt_oracle.so python3 -B -m unittest discover -s hia/tests -p test_sqrt_native.py -v
```

The authoring helper normalizes explicit HIA blocks into SSA identifiers; it
does not calculate runtime roots. Receipts bind the numeric dependency and
direct machine code with no C/Rust/LLVM/assembler/fallback codegen. Default
tests need no Rust or network. This primitive supports later audio energy
processing; it alone does not implement onset detection.
