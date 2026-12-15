# Native raw JSON to Bedrock preparation

`services/bedrock_prepare_json.hia` accepts a complete raw JSON
`CompletionRequest` document and returns the final provider body JSON, model and
metadata in one synchronous native call. JSON admission and materialization,
request schema extraction, Context validation, Bedrock settings resolution,
body conversion and final serialization all execute as direct HIA machine code.

The public source document is the request itself. It does not contain the
test oracle's `{ "request": ..., "streaming": ... }` transport envelope;
streaming is a separate scalar argument.

## Semantic boundary

The sequence is the original default `serde_json 1.0.151` **JSON to Value**
semantics, followed by **Value to CompletionRequest** schema conversion and
the original Bedrock `adapter::prepare` policies. It matches the existing
[CompletionRequest JSON](completion_request_json.md) boundary. It does not
claim direct `serde_json::from_slice::<CompletionRequest>` visitor behavior.

Objects therefore retain the last occurrence of each decoded key, sort the
retained keys, and pass one canonical Value to schema extraction. These inputs
have the same retained model:

```json
{"model":"..","model":"m","context":{"messages":[{"role":"user","content":"hello"}]}}
```

```json
{"model":"..","mod\u0065l":"m","context":{"messages":[{"role":"user","content":"hello"}]}}
```

All JSON values are admitted before duplicate replacement. Invalid UTF-8,
unpaired surrogates, overflowing numbers or excessive nesting in a shadowed
member still cause the parser to reject the source. Unknown request fields
also undergo JSON admission before schema rules can ignore them. Unicode
normalization is not performed.

The [Value Prepare](bedrock_prepare.md) contract supplies role merging, system
extraction, media and S3 admission, provider reasoning, tools and tool choice,
noop insertion, extra fields, exact final JSON bytes and policy error order.
All 217 inherited Core function definitions remain unchanged in this module.

## Public ABI

```text
pc_bedrock_prepare_json_size(
    source:readbuf, streaming:u32, metadata:mutbuf
) -> u32

pc_bedrock_prepare_json_write(
    source:readbuf, streaming:u32,
    json:mutbuf, model:mutbuf, metadata:mutbuf
) -> u32
```

Both entries return zero on success. Borrowed arguments become a pointer and
unsigned 64-bit extent. The foreign result places ABI status in the high
32 bits and the Core result in the low 32 bits; inspect the ABI status first.
Streaming must be zero or one.

Success writes exactly 32 bytes of little-endian metadata:

| u32 index | Field |
| ---: | --- |
| 0 | Version, `1` |
| 1 | Final provider JSON bytes |
| 2 | Model bytes |
| 3 | Noop tool inserted, `0` or `1` |
| 4 | Streaming mode, `0` or `1` |
| 5–7 | Reserved, zero |

`write` copies the complete UTF-8 JSON and model into the caller's respective
buffers. No NUL terminator is appended. Only the reported prefixes and the
first 32 metadata bytes change; all tails remain untouched.

`size` performs the entire transaction, including actual serialization into a
private owner, and publishes only metadata. There is no hidden state between
size and write. A caller using both entries must keep the source immutable
across the sequence. Each call requires the source to remain live and immutable
until return. The completed outputs contain their own bytes and retain no
reference to the original input or private forest.

## Errors and ordering

| Core status | Meaning |
| --- | --- |
| `0x80001501` | Streaming is not zero or one |
| `0x80001503` | An outer, parser or inherited Prepare private allocation failed |
| `0x80001504` | Explicit parser, forest, Context, body or final JSON profile exceeded |
| `0x80001505` | Unexpected private parser capacity disagreement |
| `0x80000001` | Invalid JSON, UTF-8 or escaped surrogate |
| `0x80000003` | Default Value nesting limit exceeded |
| `0x80000004` | Number outside the selected default serde finite range |
| `0x80001402` | Insufficient caller JSON, model or metadata capacity |
| `0x80001405` | Inherited Prepare internal disagreement |
| `0x80001201`–`0x80001207` | Inherited request admission statuses, with allocation/profile remapped as above |
| `0x80001210`–`0x80001220` | Original Context semantic errors |
| `0x80001230`–`0x8000123b` | Original Bedrock settings errors |
| `0x80001010`–`0x8000101c` | Original Bedrock adapter errors |

The inherited admission statuses for malformed forests, invalid root indices or
private capacity errors are not expected from this driver's own successfully
constructed forest. They remain distinct forwarded statuses rather than being
silently treated as schema errors.

Foreign buffer checks run first. The Core streaming check runs next. Parsing,
request schema, Context policy, settings policy, body construction and final
serialization finish before any caller output capacity can replace their
result. For example, zero-sized output buffers still return a malformed JSON
error, a Context error or an invalid model error when the corresponding input
fails at that stage. Private allocation failures remain possible while doing
this work.

The parser inherits its documented competing-invalid-input behavior. Exact
serde diagnostic strings, line and column positions, and a total priority
ordering among multiply malformed JSON fragments are outside this ABI.
Provider and Context/Settings status ranges retain the qualified original
policy ordering.

On every nonzero result, **all caller output bytes remain unchanged**. Once
the first caller output byte is written, only nonfallible copy, metadata
publication, loan ending, memory erasure and release remain.

## Explicit profile

Every foreign buffer, including the raw source, is at most 1,048,576 bytes.
The inherited [JSON forest](json_forest.md) profile admits at most 32,768
original lexical tokens and 21,845 retained Value rows, with the default
127-container nesting limit. Shadowed duplicate members count toward original
tokens. A document can be valid JSON yet exceed this profile.

The Context descriptors and pool, resolved descriptors, body forest and pool,
and final JSON retain the existing [admission](bedrock_admission.md) and
[Prepare](bedrock_prepare.md) limits. A final JSON body of exactly 1 MiB is
supported when the other profiles fit; a larger body produces the explicit
profile status before any caller output is touched.

The original typed prepare corpus contains two large redacted byte arrays whose
intermediate JSON Value forest exceeds this bounded representation and 18
post-serde nonfinite floating-point cases. They are listed separately and are
not counted as successful raw-entry comparisons. The qualified typed entry
owns those boundaries. All 42 finite bit-override corpus cases were encoded as
actual JSON numbers and executed against the original Rust adapter without
postparse overrides; their original results matched the earlier observations.

The foreign wrapper rejects excessive extents, nonempty null pointers, pointer
wrap and every overlap involving a mutable buffer. Unaligned pointers are
supported. The caller supplies live allocations and exclusive mutable access
for the complete call. Integer span checks cannot establish the validity of
arbitrary addresses or prevent concurrent caller mutation.

## Native owners

The new driver owns three buffers: 16-byte forest metadata, parsed Value rows,
and parsed string bytes. It first sizes the forest, allocates its two buffers,
then materializes the complete source. Successful buffers are borrowed directly
by the inherited native Prepare driver. The parsed forest remains alive through
all schema, policy, body and serialization work.

The inherited driver transactionally publishes the caller's final outputs.
After it returns, the raw driver ends its read loans, erases all three outer
buffers, and releases them. Every earlier failure takes the same explicit
erasure paths for all owners acquired so far. The sizing wrapper's two
zero-length dummy owners use the pinned emitter's successful zero-allocation
path. There is no retained heap object, host JSON callback or production Rust
bridge.

## Checked Core composition

The fixed ABI profile is `bedrock_prepare_json_v1`. Its plan is
`services/bedrock_prepare_json.inputs.json`; its author is
`services/generate_bedrock_prepare_json.py`.

The author first reconstructs the entire qualified Prepare Core from the bound
original HIA units through its existing public checked-patch workflow. It then
parses the real new three-function HIA source with the pinned bounded parser
and submits those definitions to the public v2 `add_function` transaction.
Parsing grants no semantic admission. The whole original Core verifier checks
the added driver together with all existing callees, owners, effects and
resource limits. Final verification and the ordinary machine emitter run
afterward.

The narrow, previously reviewed same-block typed-integer constant pass is
applied to the new driver source. It removes **zero** constants here: the
explicit author already reuses same-block constant bindings. Original and
effective source bytes are identical. Every inherited Core function definition
is compared against its verified base and must remain unchanged.

| Resource | This module | Unchanged gate |
| --- | ---: | ---: |
| New source functions | 3 | 256 per hosted parse unit |
| New source lines | 126 | 16,384 per parse unit |
| New source bytes | 4,757 | 1,048,576 per parse unit |
| Complete Core functions | 220 | 1,024 |
| Complete Core nodes | 261,555 | 262,144 |
| Complete canonical Core bytes | 2,444,083 | 8,388,608 |

The resulting Core has 589 nodes of headroom. These figures describe the hosted
compiler path; they do not establish the separate cold compiler's function
budget or self-hosting. No compiler limits are changed, no invented AST is
admitted, and no unbound prebuilt Core replaces the source inputs.

The loader's pure filesystem identity path verifies the entire original
Prepare material and all 25 original records, then appends the new source/ABI,
author and plan records, for 28 records. The new plan binds the inherited full
function inventory, call roots, source units, author bytes, source transforms
and complete base record list. Native loading does not import an author or the
compiler. During building, the eight fixed original authors load in their
bound order, followed by the ninth fixed raw-entry author. The worker rechecks
source identity after emission.

## Qualification inputs

The retained raw oracle observations were recorded by
`tests/record_bedrock_prepare_json_oracle.py` using the source-bound original
Rust library from the qualified Bedrock body build. Each actual raw request is
inserted unchanged into the bridge transport, preserving duplicate fields,
escape spellings and order. The bridge then invokes the unchanged original
`adapter::prepare`; Python does not manufacture expected bodies or JSON bytes.

There are 3,018 raw oracle inputs: 2,742 requests from the complete original
Value-domain body corpus, 20 directed duplicate/key/number cases, and 256
Unicode, escaping, order and whitespace variants. Actual original execution
produced 1,586 prepared bodies and 1,432 policy errors in 6,036 calls. The fixture
binds every raw source hash and transport hash, recorder and support files,
original source and artifact receipt, and a canonical digest of all returned
observations. Mutation controls reject altered observations or input identity.

The runtime suite additionally exercises all 1,751 retained original JSON
parser inputs and 4,243 raw request-schema variants. Valid JSON parser
observations and independently parsed schema variants are passed through the
separately qualified Value Prepare entry and compared with the new raw entry.
This is a separate composition cross-check; it is not counted as an additional
direct original full-prepare observation. Optional fresh original request
conversions check the schemas of the actually parsed Values.

Other controls cover capacity errors after semantic failures, exact 1 MiB
source and output boundaries, profile refusals, all foreign range and alias
pairs, unaligned buffers, input immutability, output tails and canaries, and
outputs remaining independent after caller input bytes are overwritten.

## Executed qualification

All eight runtime tests passed with the actual original Rust libraries loaded
in **150.996 seconds**, with no skipped test. The run executed:

| Check | Observed count |
| --- | ---: |
| Direct original raw prepare inputs | 3,018 |
| Retained original JSON parser inputs | 1,751 |
| Raw request-schema variants | 4,243 |
| New native size/write calls outside the allocation observer | 18,197 |
| Fresh original full-prepare calls during the runtime suite | 6,040 |
| Fresh original request conversions | 5,060 |
| Separate qualified Value Prepare reference calls | 11,082 |
| Separate qualified JSON parser reference calls | 8,486 |
| Allocation baseline paths | 272 |
| Forced allocation-failure cases | 7,984 |
| Maximum simultaneously live private allocations | 21 |
| Leaked allocations / dirty releases | 0 / 0 |

With both optional original Rust library environment variables removed, all
eight tests passed again in **135.476 seconds**, using the source-bound retained
observations. The native, reference and allocation counts were identical; no
fresh Rust call was claimed in that run. An earlier retained run was interrupted
by the execution service while the last allocation test was running. Its
incomplete log was preserved and was not counted as a pass; the successful run
repeated all eight tests after the service recovered.

All 13 original adapter error classes are represented in the allocation sweep.
Every actual allocation call index on every selected baseline path was forced
to fail in turn; each returned `0x80001503`, preserved all caller outputs and
input bytes, and erased every successfully allocated private owner before
release. This includes nested allocations inside the qualified parser,
admission, body and serializer, not only the three new outer owners. The C
interposer belongs only to the test process; it does not construct requests,
parse JSON, implement policy or enter production binaries.

The emitted shared library SHA-256 is
`ecc7acd3b518a2be529009049cede0204b23df6085da3c9c6f5cf581b1708411`.
The final Core SHA-256 is
`e87b9a11d3cd3104ec40c43b02b74cb461d4474889c33dc430b7dcbc3422f840`.
The composition-material SHA-256 is
`446efe483efdb9a67cbff3ebf990236d1ef26f690f3df74feb0c595ce0872d63`.
The retained original raw fixture SHA-256 is
`9acc729b17eed700f02ebcc7b06a0d90c005da0173516eb410fd430760466c22`;
its canonical observation digest is
`f848672dd075e25c0146e67007d668bb54b470544ee299633cc5ab5d34622512`.

## Reproduce

The pinned hosted compiler and ordinary native linker are sufficient to build
the entry and its two separately emitted reference modules:

```sh
python -B hia/services/generate_bedrock_prepare_json.py --check
python -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
  --module services/bedrock_prepare_json \
  --module services/bedrock_prepare --module protocol/json_forest \
  --kind shared --output /absolute/new/native-output --jobs 1
PIPECAT_HIA_BUILD_DIR=/absolute/new/native-output \
  python -B hia/tests/test_bedrock_prepare_json_native.py -v
```

Retained original observations are mandatory. To repeat the actual original
Rust calls during this suite, also set `PIPECAT_BEDROCK_BODY_ORACLE` and
`PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE` to their source-bound original shared
libraries, with the respective build receipts beside them. The test-only
`PIPECAT_BEDROCK_BODY_DEPENDENCIES` JSON mapping can select separately built
`services/bedrock_prepare` and `protocol/json_forest` reference trees; each
library still undergoes the normal source, ABI, compiler-lock and artifact
identity checks.

To produce a new independently observed raw fixture from the already qualified
original library, without changing that oracle's frozen source:

```sh
python -B hia/tests/record_bedrock_prepare_json_oracle.py \
  --oracle /absolute/original/libbedrock_body_original.so \
  --output /absolute/new/bedrock_prepare_json_original.json.gz
```

The recorder refuses an existing output path and verifies its complete saved
evidence before reporting success. The original library is a test oracle,
not a dependency of the production HIA module.
