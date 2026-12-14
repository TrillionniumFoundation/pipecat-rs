# Native protocol kernels

`hia/protocol/base64.hia` and `hia/protocol/utf8.hia` implement bounded byte
codecs in typed HIA Core v8. They compile directly to Linux x86-64 machine code
using the compiler source pin in `hia/toolchain.lock.json`. The build driver
records the source, ABI, compiler, Core and emitted artifact hashes.

These are reusable protocol kernels. Provider clients, JSON envelopes,
WebSocket framing, TLS, network I/O and asynchronous task ownership remain
separate migration work. The existing Rust services have not been switched to
these functions by this change. Build and test Python is developer tooling;
the loaded kernel functions execute the emitted HIA machine code.

## Base64 behavior

The encoder produces the standard alphabet `A-Z a-z 0-9 + /`, with padding
when the final input group needs it and without inserted whitespace. The
decoder requires a canonical encoding: complete four-character groups,
padding only in the final group, and zero unused bits. It rejects whitespace,
the URL-safe alphabet, missing or excess padding, embedded padding, and
nonzero discarded bits. These choices follow the canonical standard-alphabet
profile described in [RFC 4648, sections 3–4 and 10](https://www.rfc-editor.org/rfc/rfc4648).

Validation completes before decoding writes its first output byte. Encoding
checks the full output capacity before writing. Consequently malformed input
and insufficient capacity leave the complete supplied destination unchanged.
Successful calls modify only the returned number of bytes. The offset encoder
starts at the supplied destination offset and preserves both the prefix and
the unused suffix. Its result is the number of encoded bytes, not the ending
offset. An offset beyond the supplied destination is rejected before writing.

| Function | Core result on success | Core error |
| --- | --- | --- |
| `pc_base64_encode` | Bytes written | `0x80000002`: destination too small |
| `pc_base64_encode_at` | Bytes written starting at `offset` | `0x80000001`: offset exceeds destination length; `0x80000002`: remaining destination too small |
| `pc_base64_decoded_len` | Required decoded bytes; validates the complete input | `0x80000001`: malformed or noncanonical input |
| `pc_base64_decode` | Bytes written | `0x80000001`: malformed or noncanonical input; `0x80000002`: destination too small |
| `pc_base64_decoded_range_len` | Validated decoded length of one selected source range | `0x80000001`: invalid range or encoding |
| `pc_base64_decode_range` | Bytes written from one selected source range | `0x80000001`: invalid range or encoding; `0x80000002`: destination too small |
| `pc_base64_decode_range_at` | Bytes written at a destination offset | `0x80000001`: invalid source range, encoding or destination offset; `0x80000002`: remaining destination too small |

An empty input succeeds with result zero. Invalid syntax takes precedence over
an insufficient decoding destination because prevalidation runs first.
`pc_b64_digit` and `pc_b64_char` are implementation helpers; their scalar ABI
is exposed by this compiler profile, but callers should use the codec entries.

Each borrowed range is limited to 1,048,576 bytes. The largest input that can
be encoded into one permitted destination is 786,432 bytes. A larger admitted
source returns the capacity error. A 1,048,576-byte canonical encoded input
can decode into at most 786,432 bytes. Calls are independent complete records.
Applications that split records must retain partial groups themselves; simple
concatenation works at three-byte input/four-character encoded boundaries.

The range entries select `[start, start + length)` in the supplied source.
They check `start <= source_len` and `length <= source_len - start` before
adding, so large or overflowing scalar ranges are rejected. Bytes outside the
selected range are ignored; the entire declared source still receives the
foreign ABI checks. Each selected range is one complete canonical Base64
record. Empty selections at the source end are valid. Offset decoding retains
the destination prefix and tail and returns a byte count, not an ending offset.
Malformed selected input takes precedence over output capacity or offset errors.

## UTF-8 behavior

`pc_utf8_validate` accepts complete, shortest-form UTF-8 encodings of Unicode
scalar values. It rejects isolated continuation bytes, malformed or missing
continuations, overlong forms, surrogate encodings, and values above
U+10FFFF. It accepts NUL, a BOM and noncharacter scalar values; it does not
normalize, strip, transcode or rewrite the input. The byte grammar is
specified in [RFC 3629, sections 3–4](https://www.rfc-editor.org/rfc/rfc3629).

| Function | Core result on success | Core error |
| --- | --- | --- |
| `pc_utf8_validate` | `0`: entire buffer is valid, including empty input | `0x80000001`: invalid or incomplete UTF-8 |

The entry validates a whole buffer of at most 1,048,576 bytes. A trailing
partial code point is invalid for this API. An incremental transport must
retain that partial code point between calls; the kernel has no hidden
cross-call state.

## Foreign-call contract

The exported native prototypes are:

```c
uint64_t pc_base64_encode(const void *src, uint64_t src_len,
                          void *dst, uint64_t dst_len);
uint64_t pc_base64_encode_at(const void *src, uint64_t src_len,
                            void *dst, uint64_t dst_len, uint64_t offset);
uint64_t pc_base64_decode(const void *src, uint64_t src_len,
                          void *dst, uint64_t dst_len);
uint64_t pc_base64_decoded_len(const void *src, uint64_t src_len);
uint64_t pc_base64_decoded_range_len(const void *src, uint64_t src_len,
                                    uint64_t start, uint64_t length);
uint64_t pc_base64_decode_range(const void *src, uint64_t src_len,
                                uint64_t start, uint64_t length,
                                void *dst, uint64_t dst_len);
uint64_t pc_base64_decode_range_at(const void *src, uint64_t src_len,
                                   uint64_t start, uint64_t length,
                                   void *dst, uint64_t dst_len, uint64_t offset);
uint64_t pc_utf8_validate(const void *src, uint64_t src_len);
```

Each HIA `readbuf` or `mutbuf` becomes a pointer/length pair at the boundary.
The native return is a packed 64-bit value: the high 32 bits are ABI status;
the low 32 bits are the Core result described above. Callers must inspect the
ABI status before using the Core result. A low-level refusal returns a zero
Core result and never enters the function body.

| High 32 bits | Meaning |
| --- | --- |
| `0` | Caller ranges passed the numerical checks; inspect the Core result |
| `1` | A range exceeds the 1 MiB extent limit |
| `2` | A nonempty range has a null pointer |
| `3` | Pointer plus extent overflows the address word |
| `4` | Overlap involving a mutable range |

Zero-length ranges may use a null pointer. A nonempty decoding or encoding
destination must be disjoint from its input. The foreign caller supplies live
allocations of the stated sizes and keeps inputs immutable during the call;
the numerical wrapper cannot establish allocation provenance or prevent
concurrent modification. These kernels allocate no persistent state.

## Reproduction

Use the Hepta revision named by `hia/toolchain.lock.json`. The compiler may be
a full checkout or an exact source export; the build verifies the pinned file
contents in either case.

```sh
export PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned/Hepta
python3 -B hia/tools/build.py \
  --module protocol/base64 --module protocol/utf8 \
  --output /tmp/pipecat-protocol-native
python3 -B hia/tests/test_protocol_native.py \
  --report /tmp/pipecat-protocol-native-test.json
```

The output directory must be new. The build writes ELF objects, shared
libraries, source/Core snapshots, per-module receipts and an aggregate
`build.json`. Python 3.11 or newer and GNU `ld` are required for this hosted
build route. There is no automatic compiler upgrade or alternate backend.

For tests against an already built tree:

```sh
PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-protocol-native \
  python3 -B hia/tests/test_protocol_native.py
```

The loader checks current source/ABI/lock hashes and the library hash against
the build receipt before loading. Normal test execution builds fresh native
modules in temporary directories. Missing prerequisites fail the tests instead
of skipping them.

## Qualification coverage

The test harness calls the generated libraries through `ctypes`. Base64
results are compared with Python's standard library. Because alphabet and
padding checks alone need not enforce zero discarded bits, the independent
decoding oracle also requires `b64encode(decoded) == supplied_input`.
See the [Python base64 API](https://docs.python.org/3/library/base64.html).
UTF-8 validity is compared with Python's strict UTF-8 decoder.

The suite covers:

- RFC 4648 test vectors and every alphabet lookup input.
- All 256 one-byte and all 65,536 two-byte raw values through native Base64
  encoding, validation and decoding.
- Every one-byte Base64 pad-bit combination, all final-digit values for a
  two-byte group, invalid alphabet positions and deterministic random records.
- Aligned record chunks, malformed late groups, all undersized capacities for
  representative payloads, destination canaries and input immutability.
- The maximum encoded extent and wrapper refusals for null pointers,
  overlapping mutable ranges and excessive extents.
- All 1,112,064 Unicode scalar values, excluding surrogate code points, in
  complete-code-point batches no larger than 65,536 bytes.
- All 256 one-byte and all 65,536 two-byte byte strings against strict UTF-8
  decoding; overlong/surrogate/range/truncation vectors and deterministic
  random/mutated records; the 1 MiB input boundary.

The optional test report records the exact test-file and native-module
identities, actual case counts, failures and elapsed time. These controls
qualify the two bounded kernels. They do not qualify a provider protocol,
concurrent pipeline, live network connection or complete application rewrite.
