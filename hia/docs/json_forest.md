# Native JSON to typed Value forest

`protocol/json_forest.hia` constructs the [typed Value forest](value_forest.md)
from a complete JSON document. Admission, string decoding, numeric
materialization, decoded-key ordering, duplicate replacement, compact string
storage and publication run as direct HIA machine code.

The target is the original default `serde_json 1.0.151` Value parser from
`rust/Cargo.lock`, with only its default/std features. Integer variants,
floating fallback and exact binary64 bits come from the qualified
[Number parser](json_number.md). The complete source is first checked by
[Value admission](json_value.md), including the default 127-container limit and
every number and string in values later shadowed by duplicate keys.

## Public ABI

```text
pc_json_forest_size(source:readbuf, metadata:mutbuf) -> u32
pc_json_forest_parse(source:readbuf, nodes:mutbuf, strings:mutbuf,
                     metadata:mutbuf) -> u32
```

Both entries return zero on success. Each borrowed argument becomes a pointer
plus an unsigned 64-bit extent. The foreign return packs ABI status in the high
32 bits and the Core result in the low 32 bits. Check ABI status first.

Success writes exactly 16 bytes of little-endian metadata:

| Offset | u32 field |
| ---: | --- |
| 0 | Number of retained Value nodes |
| 4 | Node buffer bytes used; exactly `node_count * 48` |
| 8 | String pool bytes used |
| 12 | Original lexical token count, including keys and shadowed values |

There is exactly one root, at row zero. Nodes use the existing 48-byte forest
layout. Arrays retain input order. Objects have unique decoded keys in increasing
UTF-8 byte order; the last source occurrence of an equal decoded key wins.
For example, `{"a":1,"\u0061":{"z":2}}` retains only the second member and
its subtree. Unicode normalization is not performed.

The string pool is compact and deterministic: visit retained nodes in canonical
preorder, append an object member's key, then append its string value when one
exists. Repeated nonempty strings are copied separately. Empty strings have
offset and length both zero. Discarded duplicate subtrees do not remain in the
published pool.

Unsigned, negative signed and floating Number variants remain distinct.
`-0`, `1.0` and `1e0` are floating values; positive integral spellings within u64
remain unsigned. Floating negative zero is preserved.

`size` performs complete construction in private owners and publishes only
metadata. `parse` repeats that work, checks all destination capacities, then
emits the forest and metadata. The caller keeps the source immutable across a
size/parse sequence. No hidden state links the two calls.

## Errors, profile and output atomicity

| Core result | Meaning |
| --- | --- |
| `0` | Complete successful publication |
| `0x80000001` | Invalid JSON, UTF-8 or escaped surrogate |
| `0x80000003` | Default Value nesting limit exceeded |
| `0x80000004` | Number outside the selected default serde finite range |
| `0x80000b01` | Insufficient node, string or metadata capacity |
| `0x80000b02` | Private owner allocation failed |
| `0x80000b03` | Explicit token or retained-forest profile exceeded |

Every external buffer is at most 1,048,576 bytes. There may be at most **32,768
original lexical tokens** and **21,845 retained Value rows**. A document whose
duplicates would collapse to a small object can still exceed the original-token
limit. That is an explicit profile rejection, not malformed JSON. These bounds
do not establish the original application's unbounded allocation behavior.

Checks run in this order: complete Value admission; original-token profile;
16-byte metadata capacity; private allocation and materialization; retained-row
profile; final destination capacities; publication. An invalid suffix is rejected
before a token-limit error. Short metadata is rejected before tree allocation.
Competing malformed syntax, numeric-range and nesting error priority is inherited
from Value admission; serde diagnostic strings, line/column reporting and
multiply-invalid error priority are outside this ABI.

On any failure, **all caller output bytes remain unchanged**, including metadata.
On success, only the reported node/string prefixes and the first 16 metadata
bytes change. Input bytes and destination tails are preserved. Empty string
output permits a null pointer with zero extent. No terminator is appended.

The foreign wrapper rejects excessive extent, nonempty null pointers, address
wrap and every overlap involving a mutable buffer. Buffers may be unaligned.
The caller supplies live allocations and exclusive mutable ownership for the
whole synchronous call. Numeric checks cannot prove pointer validity or protect
against concurrent caller mutation.

## Native construction and ownership

Five checked private owners hold lexical descriptors, a token table, decoded
strings, a two-half merge index and a 64-byte numeric workspace. Total requested
bytes are `112 * lexical_tokens + source_bytes + 64`, at most **4,718,656 bytes**
in this profile. Caller output storage is additional.

Decoded object keys are stably merge-sorted by parent and byte sequence. Equal
keys retain source order; retaining the final member implements last-wins
replacement without quadratic insertion. Arrays are linked in source order.
Iterative traversal measures and emits only reachable retained nodes; discarded
subtrees do not contribute rows, strings or counts.

All fallible parsing, materialization and checks finish before the first caller
output write. Publication performs no allocation or parsing. Every private owner
is erased before release on successful, capacity, profile and allocation-failure
paths. There is no persistent heap object or Rust allocation-layout claim. The
emitted library uses the pinned backend's declared allocator/memory/trap imports,
with no host JSON or numerical callback.

## Executed qualification

All nine native tests passed in 7.921 seconds with a freshly compiled original
Rust library loaded: 1,751 retained inputs, 2,482 live original calls, 4,964
native calls and 1,298 complete forest-to-JSON round trips. No test was skipped.
Successful observations require exact node, string, metadata and serialized
bytes. Independent controls cover decoded duplicate keys, 256 generated trees,
all short capacities on representative documents, row/token/byte limits,
unaligned and overlapping buffers, unchanged inputs and unused tails.

Allocator controls exercise 44 success/refusal paths and inject 160 failures,
covering every observed allocation. Every failure preserves all public output;
all allocated owners are erased and released. Nine fixture-mutation controls
reject changed observation bytes, status or counts without a matching receipt.

The original library and retained observations were built by
[GitHub Actions run 49452908422](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49452908422)
at commit `fe71be5ee58696eccc69cfc6c73b75417dfce103`. The actual original run
made 3,049 forest calls, 5,645 parser calls and 2,596 serialization calls. Its
1,298 accepted Values came from 1,751 inputs. Locked dependency archives,
compiled serde/zmij sources, fixture identity, execution digest and every
artifact in the source-bound envelope were checked before local live replay.
The fixture SHA256 is
`0f8ae529aefb578b674ecc0231b8b08402f62646c7fa46da60cc8748d846dbb1`;
the original shared-library SHA256 is
`5e18fec3b70c61bba81f85a5b10ab07d87ec04b6b660594a8afa8e0fe41b2fcb`.
This original-evidence job is separate from the whole native application gate.

## Reproduction

```sh
PIPECAT_HEPTA_ROOT=/absolute/Hepta-pinned \
python3 -B hia/tools/build.py --module protocol/json_forest \
  --module protocol/value_forest --module protocol/value_json \
  --output /absolute/new-json-forest-build

PIPECAT_HIA_BUILD_DIR=/absolute/new-json-forest-build \
python3 -B -m unittest discover -s hia/tests -p test_json_forest_native.py -v
```

The test-only original bridge calls unchanged `serde_json::from_slice::<Value>`,
observes its actual variants and BTreeMap contents, and flattens them into the
specified transport layout. Its second entry invokes real `serde_json::to_vec`
on that original Value. The builder records the compiler, locked dependencies,
exact features, artifact hash and authenticated upstream source files. This test
transport is not a production dependency.

```sh
python3 -B hia/tests/build_json_forest_oracle.py \
  --cargo /absolute/rust-1.99.1/bin/cargo \
  --rustc /absolute/rust-1.99.1/bin/rustc \
  --output /absolute/new-json-forest-oracle \
  --fixture hia/tests/data/json_forest_original.json.gz
```

The builder uses the existing locked Cargo registry cache with `--offline`.
Optional `PIPECAT_JSON_FOREST_ORACLE` points to the resulting library for live
paired calls. Ordinary CI always requires and checks retained original
observations; absent fixtures or changed input/source identity fail instead of
skipping. The execution receipt binds the canonical observation SHA-256, case
count and actual original entry counts. Original parse counts include the two
fresh parses performed by the serialization entry for each retained value.
Mutation controls reject changed nodes, strings, metadata, canonical bytes,
acceptance results or call counts with an unchanged receipt. Retained canonical
bytes also test parser-to-serializer composition.

This component constructs a complete typed Value within its explicit profile.
Context schemas, provider request preparation, network ownership, asynchronous
lifecycle and whole-application replacement require separate integration gates.
