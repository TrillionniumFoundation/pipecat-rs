# Native raw JSON normalization

## Boundary

`protocol/json_normalize` converts a complete raw JSON document into the compact
UTF-8 bytes produced by the original default `serde_json 1.0.151` parser and
`Value` serializer. The production path is entirely HIA: it composes
`protocol/json_forest` and `protocol/value_json`, including their source-bound
admission, string decoding, number conversion, decoded-key sorting, duplicate-key
resolution and serialization dependencies.

Two new HIA functions produce a 107-function direct native closure. There are no
host parser, serializer or floating-point formatting calls. The dynamic imports
are `abort`, `calloc`, `free`, `memset`, `memcpy` and `memmove`, implementing the
existing native runtime's memory and trap operations.

This module supplies the raw JSON to compact bytes boundary. Complete Context,
provider requests, network transport, sessions and crate retirement have their
own integration requirements.

## Interface

| Export | Logical arguments | Successful result |
| --- | --- | --- |
| `pc_json_normalize_size` | `src:readbuf` | Required normalized UTF-8 byte count |
| `pc_json_normalize_write` | `src:readbuf, out:mutbuf` | Normalized bytes written |

The Linux x86-64 borrowed ABI expands each buffer into a pointer and a 64-bit
length. Its physical result is a `u64`: high32 contains the foreign-range status,
and low32 contains the HIA result. Every foreign extent has a 1 MiB maximum.
Successful JSON output is nonempty and at most 1 MiB. `size` builds and validates
the same parsed Value as `write`; it does not estimate the result from input
length or copy the original spelling.

The input must remain unchanged for the complete synchronous invocation.
`write` requires its whole output extent to be disjoint from the input extent.
Empty output ranges, including a null pointer with zero length, are valid ABI
arguments and subsequently fail the full-output capacity check for a valid
document. Unaligned valid input and output ranges are supported. Bytes after
the successful returned length are preserved.

## Values and error precedence

The module retains the dependency error identities rather than converting
different refusal causes into one status.

| Low32 value | Meaning |
| --- | --- |
| `0x80000001` | JSON syntax, string or UTF-8 admission failure |
| `0x80000003` | Original default JSON nesting profile exceeded |
| `0x80000004` | JSON number is outside the original finite-number profile |
| `0x80000b02` | Composition or JSON forest temporary allocation failed |
| `0x80000b03` | JSON forest lexical-token, row or string profile exceeded |
| `0x80000a03` | Caller output capacity is smaller than the normalized document |
| `0x80000a04` | Serializer numeric workspace allocation failed |
| `0x80000a05` | Normalized document exceeds the 1 MiB output profile |

Unexpected internal dependency errors are forwarded unchanged. The forest
parser's small-buffer error and the serializer's malformed-forest/index errors
cannot arise from an unchanged admitted input and the sized private owners in
this composition.

Foreign extent, null, address-wrap and mutable-overlap refusals precede HIA and
return high32 statuses 1, 2, 3 and 4 respectively. Within HIA, the order is:

1. Allocate the private 16-byte forest metadata owner.
2. Perform forest sizing, including complete document admission and forest
   profile checks.
3. Allocate exactly the reported node and string byte counts; parse into those
   private owners.
4. Validate and measure the resulting root using the Value serializer. Check its
   independent output profile, and then the caller's capacity for `write`.
5. Publish the full result and clear/drop all private owners.

Consequently, an injected first allocation failure is reported before syntax
admission. With functioning allocation, malformed input and forest profile
errors precede a small caller capacity. The serializer allocation and output
profile checks also precede that capacity check. `size` and `write` therefore
report the same input and profile failures; only `write` can report caller
capacity exhaustion.

## Semantics

Whitespace and original escape spellings are removed by parsing. Object keys
are ordered by their decoded UTF-8 bytes. Repeated equivalent decoded keys keep
the final value. Every earlier value is still parsed and validated, so an
invalid number or surrogate in a discarded duplicate is an error.

Integer and float variants retain the original parser's distinctions. For
example, `-0` normalizes to `-0.0`, and `1e0` normalizes to `1.0`. Finite binary64
numbers use the original shortest formatting and exponent rules. Strings use
the original serializer's escaping, including its short control escapes,
lowercase hexadecimal escapes for other controls and preserved UTF-8 for
ordinary Unicode. No Unicode normalization is performed.

The independent source and output limits matter. A document of 1 MiB can
normalize to more than 1 MiB because a number's output spelling can grow. The
tests retain both exact-output-limit success and input-within-limit/output-over-
limit refusal. Forest row and lexical-token limits remain in force even when
the final compact JSON would be small.

## Ownership and failure atomicity

The composition owns a 16-byte metadata buffer and exact-size node/string
buffers. It obtains lengths from the successful forest size metadata:
`[node_count, node_bytes, string_bytes, lexical_tokens]`, four little-endian
`u32` fields. A zero-length string pool remains a valid empty owner. The two
forest passes perform their existing bounded temporary allocations; all of
those owners are managed and erased by the dependency itself.

All loans end before their owners are cleared or dropped. Every returning path,
including partial allocation success, zero-length owners, parse failures,
output profile refusal and short caller capacity, clears the complete owned
extent before dropping it.

Parsing and sorting only write private memory. For `write`, the serializer
finishes its allocating size pass and full caller-capacity check before its
first output store. Its subsequent deterministic emission pass allocates
nothing and has no recoverable failure branch. The composition performs only
loan release and owner cleanup after it returns. This preserves every caller
output byte on every returned failure without allocating an additional output
copy.

## Verification

All eight retained tests passed locally in 19.323 seconds with the newly built
original Rust shared library loaded. The run checked 1,751 retained inputs,
including 1,298 successful normalized documents, and made 4,196 native calls.
Every valid retained output also received a fresh original size call and a
fresh full-byte call: 2,596 live original calls, all matching. The remaining 453
inputs exercise admission/profile refusals, with the parser's documented
admission-class policy for mutations containing multiple competing errors.

The same source-bound original library also passed all nine `json_forest`
tests: 1,751 retained inputs, 2,482 live original calls, 4,964 native calls and
1,298 typed-forest serialization round trips. Both suites ran without skips.

`hia/tests/test_json_normalize_native.py` compares the combined entrypoints with
the JSON forest fixture's retained `normalized` bytes. Those bytes are produced
by the unchanged original `serde_json::from_slice::<Value>` followed by
`serde_json::to_vec`. The fixture reader verifies its original source identities,
locked dependencies and authenticated serde/zmij source inventory. Each case is
also matched to its label, exact input SHA256 and shared input-corpus digest.
Setting `PIPECAT_JSON_FOREST_ORACLE` adds fresh original size and output calls for
every retained valid case.

The original evidence was built and executed by GitHub Actions run
[49452908422](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49452908422),
job `152230553092`, at source commit
`fe71be5ee58696eccc69cfc6c73b75417dfce103` and tree
`9107279d47389e0114819355169059d33329a007`. The fixed Rust 1.99.1 toolchain
compiled unchanged locked crates after an independently checked 11-crate
prefetch, then ran the original builder offline. That original evidence run
performed 3,049 forest calls, 5,645 total parser calls and 2,596 serialization
calls. Its observation transcript SHA256 is
`0143bda27c9167f3d0ada24f8875c272555df19584538516b4dc1da97b3c6877`.

The downloaded artifact's ZIP digest was checked against GitHub's artifact
metadata before extraction. All six source-input hashes, all 19 artifact files,
the commit/tree/run envelope, fixture execution receipt and authenticated
serde/zmij source inventory were checked locally before loading the library.
The original shared object SHA256 is
`5e18fec3b70c61bba81f85a5b10ab07d87ec04b6b660594a8afa8e0fe41b2fcb`;
the retained fixture SHA256 is
`0f8ae529aefb578b674ecc0231b8b08402f62646c7fa46da60cc8748d846dbb1`.

Independent controls cover decoded duplicate keys, UTF-8 ordering, escaping,
256 deterministic nonfloating documents, every short capacity for representative
outputs, exact and oversized 1 MiB output, invalid syntax/range/depth, forest row
limits, foreign range rejection, mutable overlap, adjacent disjoint ranges,
empty ranges and unaligned buffers. The native build receipt and reproducible
generator are checked as part of the suite.

The allocator interposer executes both exports across 45 success/refusal paths,
including forest and serialized-output profile refusals, and fails every
observed allocation individually: 465 injected failures. Every
failure preserved the full caller output, every allocated owner was freed, and
every released owner contained only zeros. The observed maximum was 14
allocation requests in one call and eight simultaneous live owners. The
interposer is test-only C; production implementation and composition remain HIA.

## Build and reproduction

The compiler remains pinned to Hepta commit
`dafd797f12c3175241d5977166a243db51b2cea7` and the existing Linux x86-64 borrowed
byte profile. The ABI sidecar names `protocol/json_forest` and
`protocol/value_json` as dependencies; the ordinary build driver recursively
assembles and verifies their complete HIA source closure.

```sh
python3 -B hia/protocol/generate_json_normalize.py --check
python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
  --module protocol/json_normalize --kind shared \
  --output /path/to/new-json-normalize-build --jobs 1
PIPECAT_HIA_BUILD_DIR=/path/to/new-json-normalize-build \
  python3 -B -m unittest discover -s hia/tests \
  -p test_json_normalize_native.py -v
```

The original oracle builder and retained fixture are shared with `json_forest`;
this module does not maintain a second parser or a separate expected-output
implementation. The complete original corpus must be present for the full test
suite; it is not silently skipped if unavailable.

| Initial direct native build item | SHA256 |
| --- | --- |
| HIA source | `d27902244ee86e92b36b8462c0ed91f02dff662117e77bd78b8f59d6ef046b44` |
| ABI sidecar | `34352a90201a628b483f73bfe3b65dce28260535c030b06ae0de7dc894010dbf` |
| Assembled source closure | `873dccfc25d9e9e48ac0295cbfdcbd4cef32c51a6826dc79ccdd26eca712475a` |
| Native shared object | `a1f711b5329c5379f0acc8c7147aad6b57d7176c66e7a322d999a5dd43f246d9` |

The shared object is 548,216 bytes. Subsequent dependency changes require a fresh
source-bound build and full verification; `native.load_module` rejects a stale
artifact or source inventory.
