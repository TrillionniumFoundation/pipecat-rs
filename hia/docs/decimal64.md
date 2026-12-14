# Finite decimal text to binary64

This module supplies finite decimal conversion for protocol fields whose
original implementation calls Rust's str-to-f64 parser. The executable
implementation is [decimal64.hia](../numeric/decimal64.hia), emitted directly
by the pinned HIA Core compiler. Its inputs and outputs are integer bytes;
it does not call Rust, Python, libc floating conversion, or a host math routine.

This contract is distinct from default serde_json Number construction.
The default serde_json parser can round decimal significands through a
different intermediate arithmetic sequence. Using this module in its place
without a separate comparison would be incorrect. It is also distinct from
JSON lexical admission: leading plus signs, leading zeroes, a missing integer
part or a trailing decimal point are accepted here.

## Public boundary

The borrowed export is:

    pc_decimal64_parse(source: readbuf, start: usize, length: usize,
                       work: mutbuf, output: mutbuf) -> u32

The source interval is parsed in full. Accepted syntax consists of an optional
ASCII sign, decimal digits with at most one optional decimal point, and an
optional e/E exponent with an optional sign. At least one significand digit
and, when present, at least one exponent digit are required. Whitespace,
non-ASCII digits, NUL suffixes, underscores, hexadecimal notation and
non-finite words are refused.

Success writes the exact nearest-even finite IEEE binary64 bit encoding as
eight little-endian bytes. Negative zero and negative underflow to zero retain
the sign. Overflow to infinity is refused; gradual underflow is supported.

| Result | Meaning |
|---|---|
| 0 | Finite result written |
| 0x80000001 | Invalid decimal text or a non-finite result |
| 0x80000002 | Work shorter than 2112 bytes or output shorter than 8 |
| 0x80000003 | Invalid interval within source |

Interval checks precede capacity checks. On every native failure the output
is unchanged. Work is scratch and can change after admission. Only its first
2112 bytes and the output's first eight bytes may change. Both buffers may be
larger, with their tails preserved.

The common borrowed ABI adds its own status in the high 32 bits of the foreign
u64 return value. Check that first. Each range is limited to 1 MiB, mutable
ranges must be disjoint from other nonempty ranges, and the caller must supply
live allocations. Numeric address guards do not establish allocation lifetime.

## Integer conversion and rounding

The workspace contains a 64-byte header and two arrays of 256 base-2^32 limbs.
The scanner counts all significant digits, retains the first 1200, and records
whether any discarded digit was nonzero. Leading zeroes do not consume the
significant-digit budget. Fractional and exponent counts determine the exact
decimal scale of the retained prefix.

An exponent magnitude is saturated at ten million while all remaining
characters are still consumed and validated. The 1 MiB source bound limits
the possible compensating digit and decimal-point counts to less than that
magnitude. Saturation therefore cannot change a finite nonzero result into
another representable magnitude.

The retained decimal prefix is represented as an exact ratio N/D using
integer multiplication by ten. The binary exponent comes from bit lengths
and an exact shifted comparison. Normal values are scaled to a 53-bit
significand; subnormal values use the fixed 2^-1074 unit. Integer long division
produces the quotient and exact remainder. Comparing twice the remainder
against D selects the nearest result, with even-significand selection at
equality. Carry propagation handles the normal/subnormal transition and
overflow at the largest finite value.

The retained-prefix rule is sufficient for correct rounding under this
contract. A binary64 rounding boundary is a dyadic rational. The smallest
relevant power-of-two denominator is 2^1075. Its terminating decimal numerator
has at most 769 significant digits: a significand below 2^54 multiplied by
at most 5^1075. Integral boundaries have fewer digits. A 1200-significant-digit
prefix therefore cannot put one such boundary strictly inside the open
interval between that prefix and its next decimal unit. A discarded nonzero
tail changes a tie only when the prefix itself equals the boundary; the
sticky bit handles precisely that case. Signs are applied after rounding
the nonnegative magnitude.

At the admitted adjusted exponents, a retained numerator is below 10^1200
and the largest decimal denominator is 10^1523. The subnormal scaling adds
1074 binary shifts. These values remain below the two 8192-bit workspace
capacities, including the temporary high limb used by a shift. This argument
explains the bound; it is not a machine-checked proof of the compiler.

## Independent qualification

The test-only [Rust oracle](../tests/decimal64_oracle.rs) uses actual
str.parse::<f64>(), rejects non-finite results, and reports raw bits.
Its builder requires Rust 1.98.0 and records the compiler binary hash and
verbose identity, unchanged original protocol source and Cargo.lock hashes,
the bridge and builder hashes, and the resulting library hash.

The checked-in compressed controls contain 6620 decimal inputs and 3656
AudioHook formatting inputs, from 16896 actual Rust calls across both
decimal and position parsing. Their source, generator, uncompressed content
and provenance hashes are mandatory during normal tests. Missing controls
fail; tests never silently regenerate them.

The shared 12-test decimal/position suite covers every finite binary64
exponent with both signs, exact rational half-way boundaries, subnormal and
overflow thresholds, 800–1400-digit significands, exponent saturation, invalid
UTF-8 and decimal syntax, random raw bit patterns, caller interval parsing,
workspace reuse, short capacities, alias rejection and output atomicity.

Additional full-1-MiB inputs exercise a nonzero tail beyond the retained
precision, an exact midpoint followed by a distant nonzero digit, leading
zeroes, and very long positive and negative exponents. Live qualification
compared 21095 admitted calls against the actual Rust library; all 12 tests
passed with no skips. The machine-code modules and default controls also run
in the repository-wide source-tree qualification.

This is a finite decimal and protocol-position boundary. It does not add
general floating formatting, arbitrary-precision Number values, a complete
Genesys serializer, or a native provider connection.

## Reproduce

From the repository root, use fresh output directories:

    python3 -I -B hia/tools/build.py \
      --hepta /path/to/pinned/Hepta --module numeric/decimal64 \
      --module protocol/audiohook_position --output /tmp/position-native

    PIPECAT_HIA_BUILD_DIR=/tmp/position-native \
      python3 -B hia/tests/test_numeric_positions_native.py

To add actual Rust comparisons:

    python3 -I -B hia/tests/build_decimal64_oracle.py \
      --rustc /path/to/rustc-1.98.0 --output /tmp/position-oracle

    PIPECAT_HIA_BUILD_DIR=/tmp/position-native \
    PIPECAT_DECIMAL64_ORACLE=/tmp/position-oracle/libdecimal64_oracle.so \
      python3 -B hia/tests/test_numeric_positions_native.py --require-oracle

Explicit fixture regeneration is a separate reviewable operation through
decimal64_cases.py --oracle; ordinary tests do not write the controls.
