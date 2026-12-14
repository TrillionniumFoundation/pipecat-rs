# Native AudioHook position fields

This module implements the original Genesys AudioHook position-text boundary.
It composes [finite decimal parsing](decimal64.md) in direct HIA and emits the
three-decimal fixed representation used by
[genesys.rs](../../rust/crates/pipecat-protocol/src/genesys.rs).

It accepts uppercase PT, the finite nonnegative decimal seconds text, and
uppercase S. Parsing follows the unchanged original parse_position function.
Negative zero is accepted because it compares equal to zero. A negative
decimal which underflows to negative zero is also accepted; ordinary negative
finite values are refused.

The output formatter emits PT, the seconds value with exactly three
fractional digits, and S, using nearest-even decimal rounding of the actual
binary64 input. It preserves the minus sign of negative zero.
For example, exact binary64 0.0625 emits PT0.062S and 0.1875 emits PT0.188S.

## Exports

    pc_audiohook_position_parse(source: readbuf, work: mutbuf,
                                parsed: mutbuf, output: mutbuf) -> u32
    pc_audiohook_position_format_len(bits: u64, work: mutbuf) -> u32
    pc_audiohook_position_format(bits: u64, work: mutbuf, output: mutbuf) -> u32

Work must contain at least 2112 bytes. Parsing additionally needs eight
temporary parsed bytes and eight output bytes. It returns zero and writes
little-endian binary64 bits. The temporary parsed buffer is allowed to change
when a negative result is refused; final output is unchanged on failure.

The length query and formatter return the required/written byte count on
success. They both recompute their work and do not require a hidden cached
state. The largest admitted representation, the maximum finite positive
binary64 value, occupies 316 bytes. The positive and negative zero encodings
are PT0.000S and PT-0.000S respectively.

| Result | Meaning |
|---|---|
| 0 | Position parsed successfully |
| Positive value below 0x80000000 | Format length or bytes written |
| 0x80000001 | Invalid position syntax, negative nonzero or non-finite value |
| 0x80000002 | Insufficient work, parsed or output capacity |

The common borrowed ABI status remains in high32. Input and mutable ranges
must be live and mutually compatible with the common alias policy. Larger
buffers preserve their tails. Final output is atomic on every refusal.

## Formatting arithmetic

The formatter extracts the exact binary64 significand and power-of-two
scale, multiplies the integer significand by 1000, then applies the remaining
binary scale. The product fits in u64. For negative scales, discarded
remainder comparison performs nearest-even integer rounding; larger positive
scales use the bounded limb workspace. Repeated exact integer division by ten
produces the rounded millisecond digits. The formatter then inserts the
decimal point three digits from the right and the protocol prefix/suffix.

No host floating formatter, decimal table indexed by input values, or Rust
production dependency is used. The fixed three-decimal precision is deliberate;
this is not a general replacement for Rust's formatting machinery.

## Original-source comparison

The oracle builder extracts the original parse_position function unchanged.
For formatting it selects the unique original
format!("PT{:.3}S", self.position_secs) expression and substitutes only the
receiver-field name with the oracle's scalar argument. The selected expression,
source hashes, Rust compiler identity and library hash are recorded.

Mandatory original controls cover all finite encoded exponents, random
positive and negative bit patterns, signed zeros, infinities/NaNs, exact
decimal half-way cases and adjacent binary64 values. Every result is compared
by exact bytes or exact bits. Directed tests exercise all short capacities
for small outputs, the 316-byte maximum, invalid prefixes/suffixes,
negative-underflow behavior, scratch tails and final-output atomicity.

The 12-test shared suite and its actual-Rust mode are described in
[decimal64.md](decimal64.md). This module provides position parsing and
formatting; AudioHook handshake/control messages, position accumulation,
sequence ownership, channel negotiation and resampling still need their
own native integration and acceptance.
