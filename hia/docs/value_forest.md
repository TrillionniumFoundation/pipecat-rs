# Typed Value forest ABI, version 1

This is a borrowed, allocation-free representation of complete values from the
original default serde_json::Value model. It is shared by typed Context admission
and request-body serialization. It does not parse JSON text or authenticate
caller provenance.

## Validation entrypoint

`pc_value_forest_validate(nodes: readbuf, strings: readbuf) -> u32`

Success is 0. Malformed layout, string encoding, number or tree structure returns
`0x80000801`. Both buffers are immutable; every call preserves every input byte.
The foreign wrapper separately rejects extent above 1 MiB, nonempty null and
address wrap. Read-only ranges may alias. There are no native allocations.

The caller supplies live byte ranges for the entire synchronous call. A successful
return admits this exact immutable pair. Later consumers must either retain those
same bytes unchanged or revalidate; the validator does not create a capability
that survives caller mutation. All indices and offsets below are unsigned LE.

## Node layout

Every node occupies exactly 48 bytes. The nodes buffer must be a multiple of 48.
There is no implicit header and no alignment requirement.

| Byte offset | Type | Meaning |
|---:|---|---|
| 0 | u32 | Tag listed below |
| 4 | u32 | Parent node index, or 0xffffffff for a root |
| 8 | u32 | Exclusive node index at the end of this subtree |
| 12 | u32 | Number of direct children |
| 16, 20 | u32, u32 | String value byte offset and byte length |
| 24, 28 | u32, u32 | Object member key byte offset and byte length |
| 32 | u64 | Boolean or number bits |
| 40 | u64 | Reserved, must be zero |

| Tag | Value | Payload |
|---:|---|---|
| 0 | Null | Bits and string range are zero |
| 1 | Boolean | Bits 0 or 1; string range zero |
| 2 | Unsigned integer | Any u64 bits; string range zero |
| 3 | Negative signed integer | Two's-complement i64 bits with bit 63 set |
| 4 | Finite binary64 | IEEE-754 bits; exponent must differ from 0x7ff |
| 5 | String | A bounded, valid UTF-8 range; bits zero |
| 6 | Array | Direct child sequence; bits and string range zero |
| 7 | Object | Direct keyed child sequence; bits and string range zero |

Nonnegative signed source integers are represented using tag 2, as in the
original Number representation. Float tags retain negative zero. NaN and both
infinities cannot inhabit a Value::Number; they are rejected. The separate
scalar f64 formatter may serialize such inputs as null, but that is not this
typed Number admission rule.

A leaf has child count zero and subtree_end equal to its index plus one.
Every subtree is contiguous preorder. A nonroot parent must be a strictly
earlier array or object node, and its subtree must contain the entire child
subtree. Walking the direct children by their subtree_end must exactly fill the
parent's range and match its declared count. Roots are walked the same way from
index zero to the end; sharing, cycles, gaps and unreachable/orphan rows are
rejected. Empty forests, empty arrays and empty objects are valid.

The key range is used only on the immediate children of an object. Every such
range is valid UTF-8, including an empty key. The keys must be strictly increasing
by their decoded UTF-8 byte sequence. Duplicate and unsorted keys are rejected;
validation never sorts or performs last-wins conversion. This matches the
original default BTreeMap-backed Value::Object, whose keys are unique and sorted.
A raw JSON admission stage must perform its own decoded-key last-wins operation
before publishing this layout.

Roots and array children have key offset and length both zero. Unused value
string ranges and reserved bits must also be zero. String/key ranges may overlap
or repeat in the immutable pool. Unreferenced pool bytes are allowed and need not
be UTF-8. All bytes referenced as strings or keys are checked.

## Bounds and ownership

Each foreign buffer is at most 1 MiB, giving at most 21,845 node rows. There is no
extra fixed nesting limit: within the row bound, the validator walks iteratively.
It performs no recursive calls and allocates no owner. Higher-level operations
such as Gemini history validation retain their own original depth checks.

This layout stores offsets into borrowed data, not process pointers. It is a
serialization/admission view of values and does not reproduce Rust's allocation
layout or destructor behavior. Original x86-64 Value accounting uses the actual
Rust size (32 bytes), not the 48-byte interchange row.

The validator uses one pass over nodes plus their immediate-child lists.
UTF-8 and adjacent-key comparison costs include referenced string bytes; repeated
references can cause those bytes to be checked repeatedly. No throughput or
constant-time qualification is claimed.

## Reproduction

```sh
python3 -B hia/protocol/generate_value_forest.py
python3 -B hia/tools/build.py --hepta /absolute/Hepta-pinned \
  --module protocol/value_forest --output /absolute/value-forest-build
PIPECAT_HIA_BUILD_DIR=/absolute/value-forest-build \
PIPECAT_HEPTA_ROOT=/absolute/Hepta-pinned \
python3 -B -m unittest discover -s hia/tests -p test_value_forest_native.py -v
```

## Native qualification

Eight actual native tests passed with no skips. They cover all tags and scalar
bounds, negative zero, Unicode boundaries, decoded object ordering and duplicates,
parent/subtree/count consistency, pool sharing, invalid and unused fields, exact
1 MiB string input, 21,845 rows, and an iteratively admitted 1,024-level tree.
A distinct stack-based test reference checks 512 generated forests and 2,048
seeded byte mutations. Foreign extent/null/address-wrap guards and permitted
read-only aliasing are exercised, with byte immutability and canaries checked.

The direct ELF receipt and deterministic regeneration are checked. The native
validator does not call an allocator; no allocation-failure behavior is invented
for this component. These are layout admission tests. Original Context behavior
and Value serialization require their own separate production-composition tests.
