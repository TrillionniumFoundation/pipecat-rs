# Native binary64 exponential smoothing

`audio/smoothing.hia` implements the original
[`exp_smoothing`](../../rust/crates/pipecat-audio/src/pcm.rs) expression:

```text
previous + factor * (value - previous)
```

Subtraction, multiplication and addition execute in that order through native
integer-only binary64 operations. Each rounds separately to nearest-even.
There is no fused multiply-add or algebraic rearrangement.

## Scalar ABI

```text
pc_exp_smoothing(value_bits: u64, previous_bits: u64, factor_bits: u64) -> u64
```

Inputs and output are IEEE 754 binary64 bits using the scalar SysV AMD64 integer
ABI. The result is a complete floating-point encoding, not a borrowed-buffer
status/result pair. There is no allocation, external buffer or persistent state.

Factors remain unclamped, including negative values and values above one.
A zero factor does not skip the subtraction: a nonfinite or overflowing
difference can still produce NaN. Signed zero, subnormals and intermediate
overflow/underflow follow the numeric dependency's explicitly qualified rules.

Arithmetic NaNs are canonicalized to positive quiet
`0x7ff8000000000000`. Qualification compares every non-NaN result bit for bit
and canonicalizes original Rust NaNs. Input NaN payload/sign and floating
exception flags are not preserved. The integer implementation is independent
of the host floating-point rounding mode.

## Qualification

The test-only builder extracts the actual original function body without
rewriting it and compiles it using pinned Rust 1.98.0 for baseline x86-64.
A bridge accepts/returns bits and checks that hardware uses nearest-even
with flush-to-zero and denormals-are-zero disabled.

The mandatory retained fixture binds original source, extracted function,
bridge, case generator and builder. Native tests regenerate 43,296 inputs and
compare the complete output digest with real original Rust observations:
Cartesian IEEE boundaries, arbitrary seeded bit triples, ordinary ranges,
unclamped factors, and exponent-spaced normal/subnormal cases.

The implementation run passed all four tests, including 43,296 fresh original
comparisons and 4,000 sequential smoothing steps against independent hardware
arithmetic. Artifact receipts bind `numeric/float64_ops` and
`audio/smoothing`, with direct machine-code emission and no C, Rust, LLVM,
assembler or fallback code generation.

```sh
python3 -B hia/tests/build_smoothing_oracle.py \
  --rustc /path/to/rustc-1.98.0 --output /tmp/new-smoothing-original \
  --fixture /tmp/new-smoothing-original.json

PIPECAT_HEPTA_ROOT=/path/to/pinned-Hepta \
PIPECAT_SMOOTHING_ORACLE=/tmp/new-smoothing-original/libsmoothing_oracle.so \
  python3 -B -m unittest discover -s hia/tests -p test_smoothing_native.py -v
```

The optional oracle enables fresh comparisons in addition to mandatory retained
observations. Current source and artifact hashes are checked before loading.
Rust/Python are build/test tools; the native smoothing function never calls
them. This completes the scalar primitive; onset detection, inference, devices
and surrounding pipeline integration have separate acceptance criteria.
