# Native single-call Bedrock preparation

## Qualified boundary

`services/bedrock_prepare` accepts the complete CompletionRequest represented by
the shared Value forest ABI. One native call performs Request schema extraction,
Context extraction and validation, Bedrock settings resolution, provider body
construction, and exact compact JSON serialization. It returns caller-owned
JSON bytes, model bytes and the original `noop_tool` result. Production execution
contains HIA machine code and its normal allocation/runtime imports; Python
provides authoring, compilation and test transport.

The input schema is the original `serde_json::from_value::<CompletionRequest>`
boundary. It includes the original sequence/map/enum forms and defaults. Sparse
settings overlays in the original Body oracle are a fixture construction step;
the native request schema does not silently fill missing fields inside an
explicitly present settings structure. Raw JSON parsing and its duplicate-field
visitor ordering remain separate interfaces. Provider transport and live AWS
sessions are outside this body-preparation module.

This entry removes the prior requirement for callers to create CTX1 and a
resolved settings descriptor themselves. The exact successful settings result
and Context descriptors are produced and consumed inside the same transaction.

## Interface

```text
pc_bedrock_prepare_size(
    values: readbuf, value_strings: readbuf,
    request_root: u32, streaming: u32,
    metadata: mutbuf) -> u32

pc_bedrock_prepare_write(
    values: readbuf, value_strings: readbuf,
    request_root: u32, streaming: u32,
    json: mutbuf, model: mutbuf, metadata: mutbuf) -> u32
```

Success is zero. The physical borrowed ABI returns a `u64`, with the normal
foreign range/alias guard status in high32 and the HIA result in low32. Every
foreign buffer has the unchanged 1 MiB maximum. `streaming` must be zero or one.
An invalid streaming value returns `0x80001401` before allocation or schema
work; foreign ABI rejection still precedes this check.

The input contains 48-byte Value rows and a shared string pool. The request root
may select an interior subtree or one root among several. The complete input
forest is validated, including unselected values. The caller must keep input
bytes alive and unchanged only for the synchronous call. Successful outputs
contain complete copied bytes and retain no indices, spans or owner references
into the input forest.

Success writes exactly 32 metadata bytes, eight little-endian `u32`s:

| Byte offset | Value |
|---|---|
| 0 | Version, always 1 |
| 4 | Exact final JSON byte length |
| 8 | Exact model byte length |
| 12 | Original `noop_tool`, zero or one |
| 16 | Streaming flag, zero or one |
| 20, 24, 28 | Reserved, always zero |

JSON and model outputs have no appended NUL terminator. The writer preserves
all bytes after their reported lengths and after metadata byte 31. The size
entry executes the complete transaction, including private serialization, and
publishes only metadata. It therefore performs meaningful policy and profile
checks even when metadata capacity is too small.

## Errors and ordering

For valid streaming input, the original policy order is Request schema,
Context policy, settings policy, then provider adaptation. Output capacities
are checked after all these stages and private serialization. A later small
output cannot mask an earlier original error. Checked allocation failures and
explicit profile limits can precede later semantic work; they have distinct
codes and are not reported as original Rust errors.

| Code | Meaning |
|---|---|
| `0x80001401` | Streaming is outside zero/one |
| `0x80001402` | Public JSON, model or metadata capacity is too small |
| `0x80001403` | Any private allocation failed, including nested stages |
| `0x80001404` | Context pool, Body forest/pool, embedded JSON forest, or final JSON exceeds its explicit profile |
| `0x80001405` | Unexpected Body/serializer internal result or size/write disagreement |
| `0x80001201` | Malformed Value forest or referenced UTF-8 |
| `0x80001202` | Request root is outside the forest |
| `0x80001203` | Original Request/Context schema rejected the value |
| `0x80001204`, `0x80001207` | Internal Admission capacity/invariant failures, not original errors |
| `0x80001210`–`0x80001220` | The 17 original Context policy errors |
| `0x80001230`–`0x8000123b` | The 12 original settings policy errors |
| `0x80001010`–`0x8000101c` | The 13 original provider adapter errors |

Context and settings retain separate error ranges even where their underlying
standalone components used the same numeric code. Their exact original text
mapping remains in `bedrock_admission.md`, `context.md` and
`bedrock_settings.md`. Provider mappings remain in `bedrock_body.md`.

## Ownership and atomic publication

The transaction owns seven outer buffers: a reusable metadata buffer, Context
descriptors, Context strings, resolved settings, Body nodes, Body strings and
serialized JSON. Successful Admission size/extract calls establish the Context
extents and policy before Body preparation. Body size/write establish exact
private forest extents and provider semantics. The serializer then measures
and fills the private final JSON buffer.

Every fallible call and every public capacity check precedes the first public
copy. The final commit copies JSON and the model span from the private Body
pool, writes metadata last, and performs only loan endings and owner cleanup.
All seven owners are fully overwritten with zeros before release, on success
and failure. Nested stages retain their existing erasure contracts. No model
or CTX1 descriptor is accepted from an unvalidated external producer.

The one-call fault observer measured up to 18 simultaneously live private
owners across the nested calls. All 5,000 forced allocation failures preserved
every public output byte, leaked no owner, and freed no nonzero byte.

## Checked Core composition and unchanged limits

The ABI explicitly selects the fixed `bedrock_prepare_v1` composition profile.
Its plan is `services/bedrock_prepare.inputs.json`. The ordinary build driver
reads that plan and hashes every declared source, ABI, author and transformation
helper using its non-compiling input-identity path. The material is identified
as composition JSON. Existing ordinary modules retain their previous source
assembly path and identity. The existing native test loader consumes the new
receipt through the same source/material/artifact checks.

The isolated build worker loads all eight bound authors in a fixed dependency
order from their verified source bytes. It checks each module origin and
identity, avoids unrelated cached bytecode, and refuses unlisted same-name
helpers in the source search directories. The prebuilt identity path executes
no author or compiler code. Eight build/loader controls cover every source, ABI
and author mutation, profile/plan admission, helper-name ambiguity, stale
receipts and changed libraries. After this source-origin hardening, a fresh
complete build preserved the exact Core, object and shared-library bytes.

The monolithic, unchanged-function dependency source would require 29,209
lines and 1,171,628 bytes, before the new driver. Its 308,563 Core nodes also
exceed the original 262,144-node Core gate. The implementation uses two explicit
source transformations inside this new composition:

1. `_cval_name` and `_rq_name` use exact 1..8-byte little-endian comparisons
   through the original `_vf_load`. They retain original sorted names,
   ordinals, full-length checks and ascending byte reads. Every chunk is read
   before deciding a candidate mismatch. They are new implementations with
   independently tested source identities.
2. Repeated pure integer constants are removed only when an earlier constant
   in the same block has the same type and exact integer value. Only subsequent
   operand references are rewritten. Block parameters, labels, metadata,
   types, operation order and other instructions remain unchanged. The pass
   checks local dominance and refuses ambiguous declarations, malformed
   constants, out-of-range integers and unparsed source.

The original and transformed complete source units both go through the pinned
public `assemble_program` and its whole-program verifier:

| Closed source unit | Original lines / bytes | Transformed lines / bytes | Removed constants |
|---|---:|---:|---:|
| Admission | 16,117 / 629,934 | 14,743 / 583,026 | 1,374 |
| Body | 14,649 / 607,665 | 14,040 / 587,012 | 609 |
| Value JSON | 3,081 / 110,528 | 2,915 / 104,908 | 166 |

The new source contains the two classifiers and three transaction functions:
2,029 lines and 80,527 bytes. A separate closed source unit verifies the new
classifiers with the original load helper. The real transaction source is
parsed by the pinned bounded parser, which grants no admission by itself.

The composition starts from the freshly verified original Admission Core.
`apply_program_patch` with the public `hepta.hia.patch.v2` envelope applies
explicit replacements and additions, at most 64 edits per transaction. Every
transaction verifies its full base and candidate. Existing recursive JSON
visitor groups are kept together in a single add transaction; recursion policy
remains the original Core verifier's responsibility. After all additions,
the complete Core is reverified again, checked against the exact selected
function inventory, and passed to the ordinary native emitter, which also
reverifies immutable Core.

The resulting complete program has **217 functions, 260,297 Core nodes and
2,432,333 canonical bytes**. It retains 1,847 nodes of headroom beneath the
unchanged Core gate. Hosted assembly permits 256 functions per source unit;
the separate cold bound is 128. Each parse unit retains the original 1 MiB,
16,384-line and operation limits. No compiler limit or compiler source was
changed. This qualifies the explicit hosted composition and emitted native
entry, without a self-hosted or native module-graph claim.

The plan and final composition receipt bind every original/effective function
hash, static call inventory, selected recursive group, classifier table,
constant-removal audit digest, source unit hash and public patch result. An
input change during composition is rejected. Original qualified modules remain
unchanged. The imported functions affected by the constant pass are explicitly
reported as transformed.

## Original paired execution and controls

Nine tests passed with the freshly executed locked original libraries in
42.860 seconds. The same nine tests passed without either original-library
environment variable in 46.441 seconds, using the mandatory source-bound
retained fixtures.

The full Value-domain Body corpus contributes **2,742** original prepare
comparisons. The native single-call result matches exact original compact
JSON bytes, model bytes and `noop_tool`. A further **4,243** original Request
schema/witness inputs compare the new entry with the independently qualified
stages. The fresh run performed 5,522 original prepare calls and 5,060 original
Request conversions. It counted 14,222 direct new size/write calls, plus the
separate allocation-fault calls described below.

The original Body corpus has 2,762 cases. The following 20 stay explicit and
are not counted as new-entry passes:

- Two large redacted byte arrays exceed the 1 MiB intermediate Value forest
  profile, although the separate typed Context/Body boundary can represent
  their bytes directly.
- Eighteen cases inject NaN or infinity bits after serde conversion and cannot
  be represented by a valid default `serde_json::Value` input. The existing
  typed Body interface retains their original qualification.

The other 42 finite bit-override cases enter the new Value boundary with their
exact binary64 bits. Domain exclusion labels and counts are asserted against
the source-bound original fixture.

The independent classifier review performs 182,938 cases and 365,876 original
and replacement native calls. It covers every recognized byte spelling,
every byte position replaced with all 256 byte values, unknown names, lengths,
offsets, non-ASCII bytes, unaligned pointers and the maximum pool boundary.
All 192 invalid-span child-process controls preserve the original `SIGABRT`,
including a prefix mismatch followed by an invalid trailing read. Separate
constant-pass review compares original and transformed whole-unit normalized
operation graphs, interfaces, attributes and control edges; it also exercises
typed integer boundaries, label/metadata name collisions, cross-block scope
and refusal controls.

Runtime controls cover all 17 Context, 12 settings and 13 adapter error domains;
schema/policy/capacity priority; every short metadata capacity; short model/JSON
outputs; selected subtrees and unselected forest data; foreign range and alias
guards; unaligned buffers; input immutability and output canaries. Exact final
JSON length 1 MiB succeeds, while 1 MiB plus one byte returns the distinct
profile refusal before public capacity. Context and Body pool limits are
independently exercised.

The allocation interposer runs 264 baseline paths and forces all 5,000 observed
allocation indices, with both streaming modes, both exports and small/full
metadata. It observes up to 18 simultaneously live owners, zero leaks and zero
nonzero bytes at free. The C interposer is test instrumentation, and is not
linked into the production library.

## Reproduction and identities

```sh
python3 -B hia/services/generate_bedrock_prepare.py --check
PIPECAT_HEPTA_ROOT=/path/to/pinned/hepta python3 -B hia/tools/build.py \
  --module services/bedrock_prepare --module services/bedrock_admission \
  --module services/bedrock_body --module services/bedrock_settings \
  --module services/context --module services/context_value \
  --module services/completion_request_value --module protocol/json_forest \
  --module protocol/value_json --kind shared --output /tmp/prepare-native --jobs 1
cd hia/tests
PIPECAT_HEPTA_ROOT=/path/to/pinned/hepta \
  PIPECAT_HIA_BUILD_DIR=/tmp/prepare-native \
  PIPECAT_BEDROCK_BODY_ORACLE=/path/to/libbedrock_body_original.so \
  PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE=/path/to/libcompletion_request_value_original.so \
  python3 -B -m unittest test_bedrock_prepare_native -v
```

Omit the two original-library variables to run the retained qualification path.
The pinned compiler root is still needed for the two independent review units.
`PIPECAT_BEDROCK_BODY_DEPENDENCIES` may select separately built reference modules;
the normal source, ABI, dependency, compiler and artifact identity checks still
apply. The new entry under test always comes from `PIPECAT_HIA_BUILD_DIR`.

Original adapter behavior comes from the unchanged
[`adapter.rs`](../../rust/crates/pipecat-aws-bedrock/src/adapter.rs). The source-bound
original bridges and corpus builders are
[`bedrock_body_build_oracle.py`](../tests/bedrock_body_build_oracle.py) and
[`build_completion_request_value_oracle.py`](../tests/build_completion_request_value_oracle.py).
The native transaction, independent reviews and allocation observer are in
[`test_bedrock_prepare_native.py`](../tests/test_bedrock_prepare_native.py),
[`review_bedrock_prepare_names.py`](../tests/review_bedrock_prepare_names.py) and
[`review_bedrock_prepare_constants.py`](../tests/review_bedrock_prepare_constants.py).

Qualified identities:

| Artifact | SHA-256 |
|---|---|
| Authored HIA | `fa97c62c0c588269a8f883470f3461f6f0b3fa7e5c8bd9aebb6f7caa52120971` |
| Composition material/plan | `828f33916f691bc58f2aec604ebc05e47320cccdbc112e8e83c0dfba55a238e3` |
| Final verified Core | `318c29a8e7b2cc7ac199d0f5db2bcceb141d96ad871ac7f093fa1da435af86db` |
| Native shared library | `c0b60a47a2fcdb3ff6922e039b0e3d9e9e06b34640857c3a8b73ace8a768865c` |

The receipt binds these to the complete pinned compiler inventory and every
composition input. A source hash alone is not used as a substitute for Core
verification or native execution evidence.
