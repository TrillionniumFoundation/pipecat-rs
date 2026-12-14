# Exact JSON number serialization in native HIA

## Scope and result

protocol/json_number_format implements the original locked serde_json 1.0.151 default Number and f64 output spellings, including shortest round-trip decimal digits and formatting thresholds. It contains 22 HIA functions with no imported HIA dependencies. The production path uses integer arithmetic and the zmij 1.0.23 Schubfach construction; it does not call a host floating-point formatter or a Rust/Python process. Hosted memory allocation remains part of the existing HIA execution environment.

The actual native gate passed 8 tests with no skips in 2.800 seconds on ai395. It checked 402,409 mandatory original cases and made 410,862 fresh calls into the exact locked Rust serializer. An additional 8,192 independent Python controls included 8,187 finite binary64 round trips. This is bounded component evidence. It does not close generic JSON Value serialization, Context validation, provider request construction, asynchronous transport or the whole pipecat-protocol crate.

## Public interface

All numeric bit patterns are supplied as integers. Borrowed output ranges use the repository's standard foreign ABI and its 1 MiB range ceiling.

| Export | Arguments | Result |
| --- | --- | --- |
| pc_json_number_format | tag:u32, bits:u64, out:mutbuf | written byte count or error |
| pc_json_number_format_size | tag:u32, bits:u64 | required byte count or error |
| pc_json_f64_format | bits:u64, out:mutbuf | written byte count or error |
| pc_json_f64_format_size | bits:u64 | required byte count or error |

The Number tags match the existing parser's representation: 1 is an unsigned 64-bit integer, 2 is a negative signed 64-bit integer represented by its two's-complement bits, and 3 is a finite binary64 value. Tag 2 rejects nonnegative representations; tag 3 rejects exponent 0x7ff. The raw f64 entry accepts all bit patterns and serializes infinities and NaNs to null, as serde_json does for primitive f64. Signed zero is preserved as -0.0.

| Low-word error | Meaning |
| --- | --- |
| 0x80000801 | Unknown Number tag |
| 0x80000802 | Invalid Number representation |
| 0x80000803 | Insufficient output capacity |
| 0x80000804 | Temporary allocation failed |

Foreign ABI range errors occupy the high 32 bits and are checked before entering HIA. Output on any error remains unchanged. Successful writes leave the unused tail unchanged. The size functions have no output range. These functions allocate a single 64-byte temporary owner, clear the entire owner before freeing it, and do not retain caller memory. Invalid Number tags and representations are checked before allocation. Capacity is checked after producing the complete small representation in the temporary buffer, so allocation failure can precede a capacity error.

## Decimal construction and spelling

The generator translates the pinned zmij integer algorithm into native HIA basic blocks. A 64-by-64 multiplication is decomposed into 32-bit limbs; the generated 128/192-bit products implement the upper-product and rounding decisions without native floating-point operations. The compressed table includes 28 minor powers, 23 major power pairs and 20 fixup words. All 618 reconstructed scaling powers are checked against exact Python integer arithmetic.

For binary64, the algorithm selects the shortest decimal coefficient that round trips to the same finite binary value with the original tie handling. The writer emits fixed notation for scientific exponents from -5 through 15, inclusive. Integer-valued fixed-form floats retain .0. Other values use lowercase e and an explicit exponent sign without leading zeroes. Unsigned and signed integer tags use exact integer decimal output, including u64::MAX and i64::MIN; they are never routed through binary64. Nonfinite raw f64 values write null, regardless of sign or NaN payload.

The 64-byte scratch layout keeps the coefficient at offset 0, decimal exponent at 8, reverse digits in 16..36, and final ASCII in 40..64. The longest supported representation fits in 24 bytes. The writer copies to caller memory only after the final size and capacity are known. The generator is checked by deterministic regeneration; it is a source-maintenance tool, not a production execution dependency.

## Original oracle and authenticity

The Rust oracle compiles the complete original serde_json crate and its locked dependencies, including zmij 1.0.23. It uses the dependency versions and checksums from the original repository Cargo.lock and compiles offline with Rust 1.98. The bridge invokes serde_json serialization directly. It is not a copied Python rendition of the HIA code.

Modern Cargo caches may lack .cargo-checksum.json. The builder instead hashes the cached .crate archive against Cargo.lock, then verifies every upstream src/*.rs byte against the archive member before compiling. The first builder attempt failed on the absent cache metadata file; that failed attempt is not used as passing evidence. The revised archive verification completed successfully.

Pinned reference identities:

- zmij crate checksum: 29666d0abbfad1e3dc4dcf6144730dd3a3ab225bbbdac83319345b1b44ccfc1b
- zmij src/lib.rs SHA256: 0bdb8cd6a8835af08b5ca60956df283732f1b5aa940c750b1ec5dc78bf245b61
- serde_json crate checksum: c841b55ecdae098c80dcae9cf767f6f8a0c2cdb3416bbef72181df4d0fe73f14
- Retained fixture SHA256: 27391524577b460cc87aab4b70fce6f41d974d6d552f02ca88503ff22210dcc2
- Fresh oracle shared object SHA256: ca7e219044d1e6faedb942a7fe4927e50ef9af11754393c28ff7ce817a0d8f1d

The source adaptation retains the MIT notice at hia/licenses/zmij-MIT.txt. Its SHA256 is 23f18e03dc49df91622fe2a76176497404e46ced8a715d9d2b67a7446571cca3. The compressed integer constants and their exact upstream identity are stored in hia/protocol/data/json_number_format_zmij.json.

## Validation evidence

The corpus includes all 2,048 exponent fields with representative boundary significands and signs, small subnormals, adjacent decimal-power boundaries, deterministic pseudorandom raw binary64 patterns, integer edge cases and invalid tags. The mandatory suite checks a rolling digest of the actual native output for every retained case against the original Rust transcript. When PIPECAT_JSON_NUMBER_FORMAT_ORACLE is provided, the same run also checks fresh original Rust bytes. Ordinary CI executes every retained case without skipping the suite.

The eight tests cover:

1. Every retained original transcript group and exact output length.
2. Direct original examples, Number variants, primitive nonfinite values and size exports.
3. Independent Python shortest-byte controls and finite-bit round trips.
4. All 618 exact powers, signed-floor operations, and 8,192 limb multiplication and multiply-add controls.
5. Capacity boundaries, invalid representation precedence, untouched output and tail canaries.
6. Borrowed extent guards, null/wrapping/oversized ranges and unaligned valid output.
7. Native emission receipts and deterministic source regeneration.
8. Allocation failure at the owner boundary, zero outstanding owners, full owner erasure and unchanged caller output.

These sampled and boundary tests are extensive empirical validation, not an exhaustive proof over all 2^64 binary patterns. They make no end-to-end throughput claim.

## Native receipts and reproduction

Compiler pin: dafd797f12c3175241d5977166a243db51b2cea7. Backend: existing Core v8 direct native x86-64.

- Source SHA256: 2fd7152192b3e4d5b308466a04c5c52cf5517ad73005162958817270441e1f04
- ABI SHA256: 53ef11f174db0cd4378afb522305668413d4b19414f703422182ea88b66de088
- Assembled source SHA256: 2fd7152192b3e4d5b308466a04c5c52cf5517ad73005162958817270441e1f04
- Native artifact SHA256: 22efa453de688e5add0efbdfc191f3141c975cac278b623238a9dfc40a58080d
- Native build directory: /home/qq/work/pipecat-hia-ff19bbe34e00/json-format-native-v2
- Live log: /home/qq/work/pipecat-hia-ff19bbe34e00/json-format-live-v2.log
- Durable job: 1a274d517ba-10ced-19605, exit 0.

Generate the source with hia/protocol/generate_json_number_format.py, build this module with the repository's normal native builder, and execute hia/tests/test_json_number_format_native.py with PIPECAT_HIA_BUILD_DIR pointing at that build. The exact original builder is hia/tests/build_json_number_format_oracle.py; its --help describes the reference-root/output arguments. Set the oracle environment variable to the resulting shared object for fresh differential calls. Tests require the unmodified source dependencies and the compiler lock, not only a detached shared object.

The general migration ledger remains at zero fully rewritten crates. Reference removal is not authorized by this component's passing status.
