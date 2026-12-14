# JSON admission for the default serde_json Value profile

`protocol/json_value.hia` adds numeric range admission and the default recursion
boundary to the existing JSON grammar. Its purpose is to decide whether a
MessageFrame's JSON can enter the original `serde_json::Value` parse path.
The decision executes as direct HIA machine code, using integers and borrowed
bytes. It returns a token count; it does not construct a Value, convert decimal
numbers to binary64, unescape strings or serialize a normalized document.

The target is **serde_json 1.0.151 with its default `std` profile**, without
`float_roundtrip` or `arbitrary_precision`. The version is pinned in the Rust
workspace's [Cargo.lock](../../rust/Cargo.lock). The implementation follows the
[actual upstream parser at commit de8500740cdcabffb9734f503e4889def823cf10](https://github.com/serde-rs/json/blob/de8500740cdcabffb9734f503e4889def823cf10/src/de.rs),
including its retained significand, exponent overflow, `POW10` table and
recursion counter. The [upstream feature definitions](https://github.com/serde-rs/json/blob/de8500740cdcabffb9734f503e4889def823cf10/Cargo.toml)
make those profile choices explicit. A feature or parser-version change needs
new qualification.

## Entry points

```c
uint64_t pc_json_value_validate(const void *source, uint64_t source_len);
uint64_t pc_json_value_validate_range(const void *source, uint64_t source_len,
                                      uint64_t start, uint64_t stop);
```

The range entry validates exactly the half-open byte interval `[start, stop)`
as one complete JSON document. Offsets refer to the original borrowed source,
so a protobuf decoder can validate a MessageFrame without copying or slicing
it in a host language. Bytes outside the interval may be arbitrary and are not
examined for JSON or UTF-8 validity. Bounds must satisfy
`start <= stop <= source_len`; an empty interval is invalid JSON.

Both functions return the shared packed foreign-call result. High 32 bits hold
ABI status; low 32 bits hold the Core result when ABI status is zero.

| Core result | Meaning |
| --- | --- |
| Positive token count below `0x80000000` | Accepted JSON; keys and values both count |
| `0x80000001` | Invalid bounds, UTF-8, JSON syntax or unpaired escaped surrogate |
| `0x80000003` | More than **127** simultaneously open arrays or objects |
| `0x80000004` | Numeric range rejected by the selected serde_json profile |

The original lexical `pc_json_validate` retains its separate 128-container
limit and lexical number policy. The Value layer starts its grammar depth one
level higher to match serde_json's counter, which starts at 128 and rejects a
container when the decremented counter reaches zero. An actual compiled
`serde_json::from_slice::<Value>` confirms 127 open containers are accepted and
128 rejected.

The entire supplied borrowed buffer, including bytes outside the selected
range, is subject to the 1,048,576-byte ABI extent limit. ABI status `1` means
excessive extent, `2` means a null pointer with nonzero length, and `3` means
pointer-plus-length overflow. The source must be a live readable allocation
and remain unchanged during the call. There is no mutable output. The
[shared foreign-call contract](protocol.md#foreign-call-contract) applies.

Validation first checks the interval's UTF-8 and complete grammar, then walks
its numeric tokens. Strings and object keys are skipped as entire tokens, so
`"1e9999"` is a valid string and `1e9999` is a rejected number. Every number in
an object is checked even if a later duplicate key would replace that value
when constructing a map. Both passes only read caller memory; all failures
leave that memory unchanged. Error classes describe this admission layer;
error ordering, line/column messages and serde_json's detailed diagnostic
wording are outside the interface.

## Reproducing default numeric admission with integer operations

A mathematically rounded decimal-to-binary64 conversion is insufficient for
this profile. The default parser first retains a `u64` significand. Once
another integer digit would overflow it, that digit and further integer
digits are discarded while a decimal exponent is increased. Fraction digits
are then appended while they fit, decreasing the exponent for each appended
digit. The parser discards the remaining fraction once the next append would
overflow. Fraction accumulation is attempted afresh even after integer digits
were discarded; the HIA implementation preserves that behavior.

An explicit exponent accumulates as a nonnegative `i32`. If its magnitude
would overflow, a positive exponent with a nonzero significand is rejected;
a negative exponent or zero significand is accepted as zero. For exponents
that fit, the original parser uses saturating exponent addition/subtraction.
Within the HIA byte bound, using a wider integer for this addition preserves
the admission decision: saturation cannot cross the finite/overflow boundary
or change its sign.

For the resulting parts `(s, e)`, the default parser converts `s` to binary64
and multiplies or divides by its rounded binary64 `POW10[e]`. Admission can be
decided without implementing those conversions:

- `s == 0` is accepted for every exponent.
- Negative exponents are accepted, including values that underflow to zero.
- `0 <= e <= 288` is finite for every `u64` significand.
- A nonzero significand with `e > 308` is rejected.
- For `289 <= e <= 308`, acceptance is monotone in `s` and has one inclusive
  integer threshold per exponent.

The tests derive these twenty thresholds independently with exact Python
integers. Let `R(n)` be the integer value produced by rounding nonnegative
integer `n` to 53 significant binary bits, with ties to even. The largest
finite binary64 value and its adjacent overflow rounding boundary give:

```text
M = 2^1024 - 2^970
accept(s, e) iff R(s) * R(10^e) < M
```

All operands in that derivation are integers; no Python float or decimal
conversion is used. `R(10^e)` matches the correctly rounded positive integer
literals in the upstream `POW10` table. The boundary equality rounds to
infinity. The HIA comparison table is:

| Exponent | Greatest accepted `u64` significand |
| --- | ---: |
| 289 | 17976931348623156224 |
| 290 | 1797693134862315648 |
| 291 | 179769313486231599 |
| 292 | 17976931348623157 |
| 293 | 1797693134862315 |
| 294 | 179769313486231 |
| 295 | 17976931348623 |
| 296 | 1797693134862 |
| 297 | 179769313486 |
| 298 | 17976931348 |
| 299 | 1797693134 |
| 300 | 179769313 |
| 301 | 17976931 |
| 302 | 1797693 |
| 303 | 179769 |
| 304 | 17976 |
| 305 | 1797 |
| 306 | 179 |
| 307 | 17 |
| 308 | 1 |

`pc_json_value_parts_finite(uint64_t significand, int64_t exponent)` exposes
this scalar admission kernel and returns `1` for finite, `0` for overflow. It
is a predicate over already parsed parts, not a decimal conversion routine.

A useful regression is `1.7976931348623158e308`: the selected upstream parser
rejects it, although a correctly rounded whole-decimal conversion can yield a
finite value. `1.7976931348623157e308` is accepted. The live Rust oracle and the
committed corpus both include this distinction. The qualification assumes the
normal binary64 round-to-nearest, ties-to-even environment of the upstream
Linux x86-64 build; it does not emulate externally changed floating-point
rounding modes.

## Independent executable oracle and reproducible CI

The tests always execute the committed
[`serde_json_value_oracle.json`](../tests/data/serde_json_value_oracle.json)
corpus. Its **1,719 records** were produced by the actual unchanged upstream
`serde_json::from_slice::<serde_json::Value>` parser. It records full source
commits, crate versions/features, the bridge hash, the compiled oracle hash
and a canonical cases hash. Each record stores the source bytes as base64 and
the actual parser's acceptance/error class. Missing fixtures, changed source
pins, unexpected cases or hash mismatches fail the test; no required golden
comparison is skipped. The ordinary HIA CI job needs no Rust installation or
network access for these comparisons.

The full test run also checks exact integer arithmetic, all twenty thresholds
and their neighboring significands, significand truncation, fractional restart,
`i32` exponent overflow, nested numbers, numeric-looking strings, duplicate
keys, strict strings, the default depth boundary, random documents, borrowed
range boundaries and one-mebibyte inputs. Source bytes and allocation canaries
are checked for mutation.

From the repository root, the normal native suite is:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_json_value_native.py --report /tmp/json-value-report.json
```

To rebuild and execute the full upstream oracle, use the test-only helper:

```sh
python3 -B hia/tests/build_serde_json_oracle.py \
  --rustc /path/to/rustc \
  --sources /tmp/pipecat-serde-oracle-sources \
  --output /tmp/pipecat-serde-oracle-build \
  --fetch

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_json_value_native.py \
  --oracle /tmp/pipecat-serde-oracle-build/libserde_json_oracle.so \
  --require-oracle --report /tmp/json-value-live-oracle-report.json
```

`--fetch` explicitly permits obtaining missing repositories. Omit it for
existing source checkouts. `--source NAME=/path/to/checkout` can override any
checkout location. The `serde_core` override names the serde repository root.
The helper verifies each clean checkout's commit and manifest version against
its pins and verifies the versions exist in the workspace lockfile. It runs
each original upstream build script, then compiles the unmodified crates and
the small test bridge. No Cargo installation is needed. The optional live
oracle build needs Linux x86-64, a Rust compiler with its standard library,
a C linker and Git; the recorded qualification used rustc 1.98.0. Python
3.11 or later supplies `tomllib` for the build helper and pin checks.

The bridge, Rust crates and host compiler are exclusively test infrastructure.
HIA build receipts still require direct machine code with C/Rust/LLVM codegen,
assembler and fallback flags all false. The compiled product has no dependency
on the oracle, Python, Rust or a host JSON parser for admission.

To regenerate the corpus deliberately, pass the already built oracle and
`--write-golden hia/tests/data/serde_json_value_oracle.json` to the test script.
This mode invokes the actual oracle without loading or executing HIA. The
normal test mode never updates expected results. Adding `--require-oracle`
makes a missing live oracle an explicit error; without it, the committed
actual-parser comparisons and integer controls still run and the report
accurately records that no live Rust parser was invoked.

The qualified run passed **11 tests with zero skips** in 2.765 seconds:
50,237 HIA whole-document calls were compared to 50,237 actual Rust Value
parses, alongside 680 HIA range calls, 13,116 scalar-part calls, 33,285
threshold neighbors, 2,700 truncation/decimal controls, 10,000 random numeric
documents and 1,719 committed actual-parser records. These are observed test
results, not an exhaustive proof over all JSON documents.

This closes numeric-range admission for the selected parser profile within
the explicit byte/depth bounds. Object construction, duplicate-key map
semantics, numeric values, normalized JSON re-encoding and network/provider
runtime integration require their own implementations and qualification.
