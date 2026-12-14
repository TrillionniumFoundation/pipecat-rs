# Native typed Value JSON serialization

## Qualified boundary

protocol/value_json serializes any selected subtree from the shared Value forest
v1 into the exact compact bytes produced by the original default
serde_json 1.0.151 Value serializer. HIA performs validation, tree traversal,
string escaping, integer and binary64 formatting, size calculation and output
publication. Its eight new functions compose with value_forest, utf8 and
json_number_format, giving a 39-function native closure.

Nine tests passed without skips on ai395 in 2.327 seconds. The mandatory corpus
contains 5,029 typed-forest cases and 9,173 selected-subtree observations.
A fresh locked Rust library was called for every observation: 9,171 outputs
matched byte for byte, and two original serialized lengths correctly exceeded
the explicit native 1 MiB output profile. The same nine retained tests passed
locally in 5.810 seconds, including the maximum 21,845-row deep-iteration case.

This component supplies typed Value output for native Context and provider body
work. Raw JSON text admission, duplicate-key last-wins conversion, Context
semantics, request adaptation, transport and provider sessions are separate
boundaries. The whole project and protocol crate remain partially migrated.

## Interface and errors

| Export | Arguments | Successful result |
| --- | --- | --- |
| pc_value_json_size | nodes:readbuf, strings:readbuf, index:u32 | Required UTF-8 JSON bytes |
| pc_value_json_write | nodes:readbuf, strings:readbuf, index:u32, out:mutbuf | Bytes written |

The physical borrowed ABI returns u64: high32 is the foreign-range status,
low32 is the HIA result. Every borrowed range retains the 1 MiB maximum.
The nodes buffer contains 48-byte rows specified in value_forest.md. Index can
select any admitted node, including an interior subtree. Its enclosing object
key is not emitted; the selected value is a complete JSON document. Multiple
roots may share one forest and string pool.

Every call validates the complete forest and string references before checking
the selected index. Invalid data elsewhere in the forest is rejected even if
it is outside the selected subtree. Empty forests are valid forest layouts but
have no selectable index. Inputs stay immutable and may alias each other.
The output must not overlap either input, including unreferenced input bytes.

| Low32 value | Meaning |
| --- | --- |
| 0x80000a01 | Malformed forest, payload or referenced UTF-8 |
| 0x80000a02 | Selected index is outside the forest |
| 0x80000a03 | Output capacity is too small |
| 0x80000a04 | Temporary workspace allocation failed |
| 0x80000a05 | Required JSON output exceeds 1 MiB |

Foreign extent/null/wrap/alias rejection precedes HIA and writes nothing.
Within HIA the order is complete forest validation, index admission, workspace
allocation, size/profile calculation and output capacity. Size/profile errors
therefore precede a caller's small-capacity error; an allocation failure occurs
before either of those calculations. Every error preserves every caller byte.
Success preserves output bytes after the reported length. Unaligned valid
ranges are supported.

## Ownership and atomic publication

A valid selected subtree allocates one 64-byte numeric workspace. Both size and
write operations clear all 64 bytes before freeing it on every returning path.
Invalid layout and index calls allocate nothing. Caller buffers are borrowed
only for the synchronous invocation.

The size pass walks the entire selected value without changing output. The
writer checks the profile and full caller capacity before its first output
store. The subsequent emission pass makes no further allocation and has no
recoverable failure branch. It uses the same validated immutable rows, strings
and deterministic numeric conversion as the size pass. Thus no late allocation
failure can expose a partial JSON document. The caller must keep input bytes
unchanged during the call, as required by the existing read-only foreign ABI.

The numeric workspace has the same verified private layout as
json_number_format: the final ASCII is at offset 40, with at most 24 bytes.
The serializer calls its existing integer-only _jnf_integer and _jnf_float
helpers directly on this workspace. It does not invoke the allocating public
scalar formatter separately for each number. These private helper dependencies
are source-bound in the native build receipt.

## Traversal and JSON semantics

The serializer iterates preorder rows and ascends through explicit parent
indices. It does not recurse and does not allocate a nesting stack. Each node
and each closing-container transition is processed once, in addition to
referenced string bytes and the separate forest validator's work. Repeated
references to long shared strings still cause their bytes to be processed for
each emitted occurrence; this is not a constant-time claim.

A container emits its opening delimiter, then each child in admitted order.
Children after the first receive commas. Object children emit their decoded
key and colon before their values. Parent/subtree-end links determine closing
delimiters and the next sibling. Returning from the selected node terminates
the walk, even when it has an enclosing parent in the forest.

The forest validator requires object keys to be unique and strictly ordered by
their decoded UTF-8 bytes, matching the original default BTreeMap-backed Value.
Production HIA never relies on the test fixture builder to validate those
properties. A raw JSON-to-forest stage must perform its own duplicate-key
resolution and sorting before publishing an admitted forest.

String output escapes quotation marks, backslashes, and the original short
control escapes. Other bytes below 0x20 use lowercase hexadecimal unicode
escapes. Slash, DEL, U+2028/U+2029 and other valid Unicode are preserved in UTF-8
as the original serializer does. No Unicode normalization occurs.

The unsigned and negative signed Number variants retain their integer spelling.
Finite float variants retain their binary64 representation, signed zero,
shortest digits and original fixed/scientific notation thresholds. Nonfinite
Number variants are rejected during forest admission. Primitive nonfinite f64
serialization to null belongs to the separate scalar formatter, because a
default Value::Number cannot contain those values.

## Original and independent controls

The original test bridge constructs the exact Rust Value and Number variants
from typed rows, then invokes serde_json::to_vec. It does not parse a Python
JSON string, convert integer tags through f64, or implement an alternative
expected formatter. It preserves scalar float bits and selected subtree
identity. Fixture inputs are known-valid typed forests; malformed-forest
admission is tested independently against the shared ABI's stack reference.

The builder compiles full locked serde_json 1.0.151 and zmij 1.0.23 crates with
Rust 1.98.0. All resolved dependencies are matched against original Cargo.lock.
The cached crate archives must match lock checksums and every upstream Rust
source byte must match its authenticated archive member. The receipt binds
the bridge, builder, case definitions, shared test forest builder, original
lock, compiler, dependencies and resulting shared object. These original
serde/zmij source identities are also checked against the earlier numeric
formatter qualification.

| Retained family | Forest cases | Selected values | Oversize profile refusals |
| --- | ---: | ---: | ---: |
| Directed values and multi-root selection | 30 | 76 | 0 |
| Every ASCII key/string byte and controls | 129 | 257 | 0 |
| Deterministic finite binary64 values | 4,096 | 5,060 | 0 |
| Nested arrays/objects and subtrees | 768 | 3,753 | 0 |
| Output, row and width boundaries | 6 | 27 | 2 |
| Total | 5,029 | 9,173 | 2 |

The recorder made 18,344 original calls: a size observation and full-byte call
for each output within the profile, and one original size observation for each
oversize case. All retained inputs and output transcripts are cryptographically
bound by group digests. Ordinary CI executes every retained comparison with no
Rust dependency; PIPECAT_VALUE_JSON_ORACLE adds a fresh original call for every
observation.

The additional tests cover 393 independent Python nonfloating value/string
controls, all short capacities for representative encodings, exact 1 MiB output,
foreign extent and alias refusals, selected invalid rows, 256 deterministic
layout mutations, unaligned buffers, and whole-forest validation outside the
selected subtree. The maximum 21,845-node chain contains 21,844 nested arrays
and one null leaf; exact expected brackets are constructed without recursive
Python or Rust serialization. This depth test qualifies native iteration,
not the original Rust serializer's stack behavior at that depth.

An allocator interposer exercises both exports on 39 success/rejection paths
and injects failure at all 33 allocating paths. It verifies one request on
each admitted path, unchanged caller data on errors, zero outstanding owners,
and full workspace erasure. Generation is deterministic and native receipts
show direct machine-code emission without C/Rust/LLVM production codegen.

## Receipts and reproduction

Compiler pin: dafd797f12c3175241d5977166a243db51b2cea7.
Target: existing Linux x86-64 borrowed-byte direct native profile.

| Item | SHA256 |
| --- | --- |
| HIA source | 48d1fb5131684ed9159d869972c01b0ac7c66e06d308e6ae3647bf08cf06810a |
| ABI | 78ab8ae27dacfa3c6545e7a45e74f8f868e4d5d89e33e094753a640ec36bf0fc |
| Assembled source | 8b2af9119fb8bb9406a8c5ab3e2ec92c53af85bf0df968f06315d8cdd7899fed |
| Native shared object | 5330b66fe5ca751b4ae83923e3d4d161ef623a364b17abdb0dea0da00bf0f88a |
| Original Rust shared object | 91d55e7c6d4f16a1389b2ec521f47f900fd0c3eab1338916fba5fb74cba05bba |
| Retained fixture | 44f74fb0c2cff730f5eb4c38efe4a0dd0c33ed6790feb1b887e8fe662eba571e |

The native shared object is 134,696 bytes and has the same SHA on the local
test host and ai395. Its dynamic imports are abort, calloc, free and memset.
No host serialization or floating-point formatter is imported.

The live run is durable job 1a274f123b3-10ced-19910 with exit 0.
Its complete log is /home/qq/work/pipecat-hia-ff19bbe34e00/value-json-live-v1.log,
build is value-json-native-v1, and original artifact is under
value-json-original-v1 in that same directory.

Run generate_value_json.py with --check for source consistency. Build
protocol/value_json with hia/tools/build.py and the locked Hepta checkout.
Execute hia/tests/test_value_json_native.py with PIPECAT_HIA_BUILD_DIR set to
that build and PIPECAT_HEPTA_ROOT set to the checkout. The original builder is
hia/tests/build_value_json_oracle.py; its --output must be a new directory,
with explicit --cargo and --rustc paths. Set PIPECAT_VALUE_JSON_ORACLE to the
resulting libvalue_json_oracle.so for the live differential run.

Remaining native provider work includes raw JSON admission to this ownership
view, complete Context/settings/adapter transformations, request ownership and
real transport/lifecycle integration. No crate retirement follows from this
component gate.
