# Native RTVI version negotiation

`protocol/rtvi_version.hia` implements the complete synchronous
`negotiate_version(Option<&str>)` behavior from the original
[`rtvi.rs`](../../rust/crates/pipecat-protocol/src/rtvi.rs). Version parsing,
UTF-8 admission, the advertised version, legacy flag and exact warning bytes
execute in emitted HIA machine code. There are no Rust/Python policy callbacks.

## Behavior

A syntactically valid version contains exactly three nonempty dot-separated
ASCII decimal components, each fitting `u32`. Leading zeros are accepted and
do not change the component value. No whitespace, sign, prerelease suffix or
Unicode digit is admitted as part of a numeric component.

| Client input | Advertised version | Legacy | Warning |
| --- | --- | --- | --- |
| Valid major 1 | Original input spelling, including leading zeros | True | None |
| Valid major 2 | `2.2.0` | False | None |
| Absent or empty | `2.2.0` | False | Unknown-client warning |
| Malformed component structure/value | `2.2.0` | False | Invalid-format warning containing the original input |
| Any other valid major | `2.2.0` | False | Incompatibility warning containing the original input |

Every warning has the original ` Compatibility issues may occur.` suffix.
Warnings are advisory results, not Core errors. Minor and patch versions do
not constrain a recognized major beyond their `u32` syntax/range admission.
For example, `0001.004294967295.0000` advertises itself as legacy, while
`2.4294967295.4294967295` advertises `2.2.0` without a warning.

## Interface

```c
uint64_t pc_rtvi_version_measure(const void *version, uint64_t version_len,
                                 uint32_t present,
                                 void *metadata, uint64_t metadata_len);
uint64_t pc_rtvi_version_negotiate(const void *version, uint64_t version_len,
                                   uint32_t present,
                                   void *advertised, uint64_t advertised_len,
                                   void *warning, uint64_t warning_len,
                                   void *metadata, uint64_t metadata_len);
```

`present=0` corresponds to `None` and ignores the version bytes after the
foreign ABI checks. `present=1` corresponds to `Some` and requires valid UTF-8.
Other presence values are rejected. Malformed UTF-8 cannot represent a Rust
`&str` and is a borrowed-boundary error; well-formed UTF-8 that is not a version
is an ordinary warning result.

Success returns Core zero and writes the first 32 metadata bytes as four
little-endian `u64` words:

| Offset | Meaning |
| --- | --- |
| 0 | Legacy flag, zero or one |
| 8 | Warning-present flag, zero or one |
| 16 | Advertised UTF-8 byte length |
| 24 | Warning UTF-8 byte length, zero when absent |

The measure entry computes the exact required lengths without writing string
outputs. Negotiation writes the two strings without NUL terminators and then
metadata. It checks every required capacity before writing any output. An
absent warning leaves its entire buffer untouched. All successful writes
preserve unused tails.

The high 32 return bits use the common
[borrowed ABI contract](protocol.md#foreign-call-contract). With high status
zero, `0x80000001` means malformed UTF-8 or an invalid presence value, and
`0x80000002` means insufficient capacity in any requested destination.
Input validation precedes capacity checks. Every failure preserves all outputs.
The original method returns owned strings; these capacity errors are explicit
extensions of the caller-owned native boundary.

Every borrowed range is limited to 1 MiB. The measure result can report a
warning longer than 1 MiB because a maximum-size malformed version expands
when the warning prefix and suffix are added. Negotiation then returns the
capacity error for every admitted warning destination. A maximum-size valid
legacy version still fits and is reproduced byte for byte.

Mutable destinations must be disjoint from each other and the input. Callers
retain live, stable allocations and exclusive access to outputs throughout
each synchronous call. Numerical ABI checks do not prove allocation lifetime.

## Qualification

Seven tests passed with zero skips and 9,552 calls paired with the unchanged
original Rust negotiation function. Cases cover all 256 byte substitutions
at each version-character position, complete `u32` component boundaries,
leading zeros, absent/empty versions, Unicode and invalid UTF-8, 3,200
deterministic random versions, every short metadata capacity, exact string
capacities, 1 MiB inputs, warning expansion and foreign-buffer refusals.

```sh
export PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta
python3 -B hia/tests/test_rtvi_version_native.py
python3 -B hia/tests/test_rtvi_version_native.py \
  --build-original-oracle /tmp/pipecat-rtvi-version-oracle \
  --cargo /absolute/path/to/cargo --rustc /absolute/path/to/rustc \
  --report /tmp/pipecat-rtvi-version-test.json
```

The test oracle uses the shared RTVI source-copy builder and the original
lockfile's exact dependencies. The bridge only maps optional borrowed input
and copies the original result through the declared capacity boundary. The
normal suite compares the emitted HIA against independent expectations; the
optional original build adds direct Rust comparisons. This module does not
establish client-ready message parsing, a network session or transport policy.
