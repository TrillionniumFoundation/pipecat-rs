# Native Bedrock request admission

`services/bedrock_admission` owns the native transaction that converts a
CompletionRequest Value into a validated CTX1 Context and resolved Bedrock
settings. It calls the unchanged qualified HIA stages in the original order:
request schema, Context extraction, Context validation, then Bedrock settings
resolution. Successful outputs directly satisfy the resolved-input contract of
`services/bedrock_body` when the caller retains the original immutable Values.

The implementation does not send a provider request. Body construction and
Value serialization remain separate native operations. The combined
admission → body → serializer path is compared with the unchanged original
`pipecat_aws_bedrock::adapter::prepare`.

## ABI and lifetime

```text
pc_bedrock_admission_size(
    values: readbuf, value_strings: readbuf, request_root: u32,
    metadata: mutbuf) -> u32

pc_bedrock_admission_extract(
    values: readbuf, value_strings: readbuf, request_root: u32,
    context: mutbuf, context_strings: mutbuf,
    resolved_settings: mutbuf, metadata: mutbuf) -> u32
```

At the C boundary, each buffer is a pointer/length pair and the borrowed return
is `u64`: its upper 32 bits hold the shared ABI failure status and its lower
32 bits hold the Core result. Each foreign extent is limited to 1 MiB.
Unaligned buffers are supported. Immutable ranges may overlap; mutable ranges
must not overlap another mutable range or any immutable input range.

`values` and `value_strings` use `value_forest.md`. The selected request can be
a subtree in a larger forest; the entire forest is admitted. Schema behavior
is the original `serde_json::from_value::<CompletionRequest>` behavior,
including accepted structure sequences, enum representations, Option/default
rules, and exact numeric conversion. Sparse test settings are filled from the
original default before entering this interface. Production callers supplying
an explicit settings object must supply the original schema; this interface
does not invent a sparse settings patch operation.

Success returns zero. Extract publishes CTX1 descriptors, the Context string
pool, the original 64-byte resolved settings descriptor, and 32 metadata bytes.
Metadata consists of eight little-endian `u32` fields:

| Offset | Meaning |
| --- | --- |
| 0 | ABI version, 1 |
| 4 | Context root index in the input Value forest |
| 8 | CTX1 descriptor byte count |
| 12 | Context string-pool byte count |
| 16 | Resolved settings byte count, always 64 |
| 20 | Supplied request root index |
| 24 | Total input Value node count |
| 28 | Total input Value string-pool byte count |

The CTX1 output uses `context.md`; the settings output uses
`bedrock_settings.md`. Their bytes are identical to the independent qualified
stages. Context strings are copied into caller-owned storage, retaining the
shared input pool and appending opaque redacted bytes as needed. Argument and
schema node indices still refer to the **original input Value forest**.
Resolved model/system spans and additional/stop indices still refer to the
**original input Value forest and Value string pool**.

Consequently, both original input buffers must remain alive and byte-for-byte
immutable through subsequent body construction. The CTX1 and resolved outputs
must also remain unchanged. No process pointer is stored in the serialized
outputs, and metadata is not an authentication token. This transaction proves
that its published resolved descriptor was produced by the real native
resolver; it does not prevent the caller from mutating or freeing buffers after
return. Pass the successful outputs and the same original Values to
`pc_bedrock_body_size` / `pc_bedrock_body_write`, then serialize that body's
forest with `protocol/value_json`.

## Error domains and order

Context and settings originally share overlapping `0x80000bxx` result codes.
Admission translates them into distinct stage ranges:

| Admission Core result | Meaning |
| --- | --- |
| `0x80001201` | Invalid input Value forest |
| `0x80001202` | Request root outside the forest |
| `0x80001203` | Original request or embedded Context schema rejection |
| `0x80001204` | Insufficient caller output capacity |
| `0x80001205` | Checked private allocation failure |
| `0x80001206` | Explicit Context projection/storage profile refusal |
| `0x80001207` | Unexpected internal typed-view invariant failure |
| `0x80001210`–`0x80001220` | Context policy results `0x80000b10`–`0x80000b20`, respectively |
| `0x80001230`–`0x8000123b` | Settings policy results `0x80000b10`–`0x80000b1b`, respectively |

The Context range is its original code plus `0x700`; the settings range is its
original code plus `0x720`. Original error strings and InvalidRequest versus
Unsupported categories are unchanged; see `context.md` and
`bedrock_settings.md`. A bad Context therefore wins over an invalid model or
invalid maximum tokens. After a valid Context, the original settings ordering
is retained. The tests exercise all 17 Context and all 12 settings policy
results, including the otherwise ambiguous original `0x80000b10` in both
stages. Schema errors precede these policy stages.

Both size and extract run the complete schema and both policy stages before
checking caller output capacity. A zero-capacity output does not mask an
original semantic error. Checked allocation failure or an explicit profile
refusal can preempt later semantic work; they are separate outcomes and are
not reported as original invalid requests.

## Atomic ownership

The driver owns five nonzero private allocations: 128-byte request fields,
32-byte metadata reused between extraction stages, 64-byte resolved settings,
CTX1 descriptors, and Context strings. It publishes no caller bytes until all
schema, policy, allocation, and capacity checks succeed. Extract then copies
all three complete outputs and writes metadata last. No fallible operation
follows the first public copy. Size uses the same complete transaction but
publishes only metadata.

Every failure leaves every caller output byte unchanged. Success leaves tails
past the reported output lengths unchanged. All private owners are fully
zeroed before release on success and failure, including the temporary owners
allocated inside imported schema routines. No private owner escapes.

## Compilation and source identity

The full source union would exceed the unchanged 16,384-line compiler budget.
The generator selects the static call closure from qualified source functions,
without changing any imported function body. The result is **108 functions,
16,117 lines, and 629,934 bytes**, including three wrapper functions. The full
inventory contains 121 functions; all 121 definitions and calls are checked
before removing unreachable functions. Compiler limits are not increased.

`bedrock_admission.inputs.json` records every qualified source and ABI hash,
every function's original module, body hash and static calls, the complete
inventory, selected functions, generator/helper identities, and assembled
source hash. The shared strict parser rejects unparsed source, ambiguous or
indirect calls, duplicate definitions/JSON metadata keys, missing callees,
module cycles and non-ordinary source paths. Unresolved calls in unreachable
functions also reject the composition. The generator `--check` and mandatory
native tests bind this manifest to current sources and compare all retained
function bodies byte-for-byte with their originals. The native build remains
direct machine code with no C, Rust, LLVM, assembler, or fallback generation.

## Supported input domain and original qualification

Admission accepts legal default-serde Values. In the 2,762-case original Body
corpus, **2,742 cases** enter this Value interface and are paired end-to-end
with original prepare. Twenty cases remain explicitly outside this input
profile and are not counted as admission passes:

- Two 65,535/65,536-byte redacted payloads fit typed CTX1 opaque bytes, but their
  intermediate Value arrays exceed the 1 MiB forest profile.
- Eighteen oracle cases inject NaN or infinity into typed f64 fields *after*
  serde conversion. These are not representable as legal `serde_json::Value`
  numbers. The existing typed Bedrock preparation tests cover them; replacing
  them with fabricated finite Values would change the test.

The other 42 finite bit overrides are placed into admitted Value float nodes
with their exact binary64 bits and run through admission. No exclusions are
silently converted into successful cases. The tests report the complete list
of excluded original labels.

The Context projection keeps its explicit 1 MiB descriptor/pool bounds; a full
input string pool plus appended redacted bytes can therefore return `LIMIT`.
Input ABI bounds, body-output bounds, and final serializer bounds remain
separate. The interface does not claim unbounded original requests or raw
`from_slice<CompletionRequest>` duplicate-field semantics; raw JSON-to-Value
admission is a preceding operation.

Eight tests passed against retained source-bound evidence and genuine original
Rust shared objects: **2,742 paired prepare cases**, **4,243 original request
schema/witness cases**, **5,522 fresh original prepare calls**, and **5,060
fresh original request conversions**. Successful Context/settings bytes match
the independently qualified stages, original schema witnesses match, and final
model/body numeric tags/bits/exact JSON/noop results match original prepare.
The run counted 23,017 admission/reference/JSON native calls plus 6,210 body and
serializer calls. The 20 excluded cases were reported separately.

The allocation sweep covered 76 paths and forced all 540 observed allocation
failures. It measured at most six live private owners, no live owners at
return, and zero nonzero bytes at every free. Controls include all resolved
capacities below 64 and metadata capacities below 32, short Context outputs,
input/subtree/root admission, exact pool profile boundaries, unaligned buffers,
foreign range/alias guards, output tails/canaries, error priority, and static
closure/manifest mutation rejection.

## Reproduction

```sh
python3 -B hia/services/generate_bedrock_admission.py --check
PIPECAT_HEPTA_ROOT=/path/to/pinned/hepta python3 -B hia/tools/build.py \
  --module services/bedrock_admission --module services/bedrock_body \
  --module services/bedrock_settings --module services/context \
  --module services/context_value --module services/completion_request_value \
  --module protocol/json_forest --module protocol/value_json \
  --kind shared --output /tmp/admission-native --jobs 1
cd hia/tests
PIPECAT_HIA_BUILD_DIR=/tmp/admission-native \
  PIPECAT_BEDROCK_BODY_ORACLE=/path/to/libbedrock_body_original.so \
  PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE=/path/to/libcompletion_request_value_original.so \
  python3 -B -m unittest test_bedrock_admission_native -v
```

Fresh oracle replay verifies the matching source/build receipt and binary hash.
Without those optional oracle variables, the source-bound retained fixtures
still run. The optional `PIPECAT_BEDROCK_BODY_DEPENDENCIES` mapping selects
separate already-built dependency directories, always under the normal source,
ABI, dependency, toolchain, and artifact hash checks.
