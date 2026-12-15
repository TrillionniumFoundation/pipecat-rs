# Native Value-to-Context extraction

`services/context_value` converts a selected subtree of the shared typed Value
forest into the existing `CTX1` Context descriptor, then optionally applies
`Context::validate`. Its schema behavior is compared with the unchanged
`serde_json::from_value::<pipecat_services::Context>` under the repository's
locked default serde profile. The original definitions are in
[`context.rs`](../../rust/crates/pipecat-services/src/context.rs) and
[`types.rs`](../../rust/crates/pipecat-services/src/types.rs).

The module contains 22 HIA functions and a 44-function direct native dependency
closure. The initial shared object is 343,520 bytes. Production extraction,
field selection, byte conversion and validation use HIA machine code. Rust is
used only for independent test observations.

## Interface and representation

| Export | Logical arguments | Successful result |
| --- | --- | --- |
| `pc_context_value_size` | `values:readbuf, value_strings:readbuf, root:u32, metadata:mutbuf` | `0`; publishes exact output sizes |
| `pc_context_value_extract` | `values:readbuf, value_strings:readbuf, root:u32, descriptors:mutbuf, strings:mutbuf, metadata:mutbuf` | `0`; publishes the complete Context view |
| `pc_context_value_validate` | `values:readbuf, value_strings:readbuf, root:u32` | `0`; schema and original Context policy both pass |

`size` and `extract` perform schema extraction only. A correctly typed Context
that violates a service policy still has a successful extraction and complete
typed output. `validate` constructs the private view, calls
`pc_context_validate`, and returns its first policy error. This separation
retains the distinction between successful serde conversion and an invalid
service request.

The Linux x86-64 borrowed ABI expands each buffer into a pointer and a `u64`
length; `root` remains a `u32`. The physical result is a `u64`, with foreign ABI
status in high32 and the HIA result in low32. Every supplied extent is at most
1,048,576 bytes. Source ranges may alias; every range involving mutable access
must be disjoint. Unaligned live ranges and empty null ranges are supported.
The input buffers remain immutable throughout each synchronous invocation.

Metadata occupies exactly 32 bytes, as eight little-endian `u32` words:

| Byte offset | Value |
| ---: | --- |
| 0 | Descriptor bytes |
| 4 | Context string/opaque pool bytes |
| 8, 12, 16, 20 | Message, part, call and tool counts |
| 24 | Selected input Value node index |
| 28 | Reserved zero |

The descriptor uses the complete layout documented in
[`context.md`](context.md): a 64-byte header followed by 64-byte messages,
48-byte parts, 32-byte calls and 32-byte tools. Counts partition the tables in
message order. All reserved words are zero.

The selected index can identify any subtree, including a child with a former
parent and key. The entire supplied forest is admitted before selection, so a
malformed unused root or unknown-field subtree is a transport error. Call
arguments and tool parameters keep their original node indices. Their selected
subtrees represent the complete values; their former parent/key is excluded
from Context policy accounting.

The output Context pool begins with an exact copy of the entire input Value
pool. Every String retains its original offset and length, including shared
references. Bedrock redacted `Vec<u8>` payloads are appended in message/part
order. This permits repeated references to large signed-history strings without
duplicating them in the output pool. The original policy still charges every
logical occurrence, including the 8 MiB cumulative history limit. Unused pool
bytes remain unused; they are not interpreted as additional Context fields.

The caller owns all published buffers. The descriptors' Value indices continue
to refer to the supplied forest, so that forest and its string pool must remain
available and unchanged when another function consumes the view. No persistent
Rust Context, allocation layout or asynchronous ownership is implied.

## Schema details

The boundary implements serde's Value conversion forms, including sequence
representations that are easy to miss when looking only at ordinary JSON
objects. Unknown map fields are ignored. Known fields must have the original
types; there is no string/number, float/integer or boolean/integer coercion.

| Type | Map fields | Sequence form |
| --- | --- | --- |
| Context | `messages` defaults to an empty vector; `tools` and `tool_choice` default to `None` | 0–3 elements in that field order |
| Message | Required `role`; `content`, `tool_call_id`, `name` default to `None`; `tool_calls` defaults to an empty vector | 1–5 elements: role, content, tool_calls, tool_call_id, name |
| ToolCall | Required id and name Strings and `arguments: Value` | Exactly 3 elements |
| ToolDefinition | Required name and description Strings and `parameters: Value` | Exactly 3 elements |

Missing vector fields with an explicit default are empty; an explicit null is
not a vector. Optional fields accept a missing map field or null. `tools: null`
and an absent tools field are `None`, while `tools: []` is `Some(empty)`.
Message content is either a String or an array of parts; null/absence is None.
An empty parts array remains distinct from absent content and empty text.

The five roles are `system`, `developer`, `user`, `assistant` and `tool`. Roles
accept their String spelling or a single-key map whose value is null, such as
`{"assistant":null}`. ToolChoice accepts `auto`, `none` and `required` in the
same unit-variant forms. Its function variant is `{"function":"name"}`.
The String `"function"` lacks the required payload and is rejected.

ContentPart is internally tagged by `type`. It accepts a map or a sequence
whose first element is the tag. Because Content is an untagged enum and buffers
its input before trying Parts, the internal tag also accepts unsigned integer
variant indices 0–11. Negative numbers and floats are rejected as tags.

| Index / variant | Payload fields in sequence order | Total sequence length including tag |
| --- | --- | ---: |
| 0 BedrockReasoning | text, signature | 3 |
| 1 BedrockRedacted | data | 2 |
| 2 GeminiText | text, thought, signature, incomplete | 4 or 5 |
| 3 GeminiToolMetadata | tool_call_id, signature | 3 |
| 4 Text | text | 2 |
| 5 ImageUrl | url | 2 |
| 6 ImageUrlDetailed | url, detail | 3 |
| 7 InputAudio | data, format | 3 |
| 8 File | data, mime_type, filename | 4 |
| 9 Thinking | text, signature | 3 |
| 10 Refusal | text | 2 |
| 11 InlineData | mime_type, data | 3 |

All payload fields are Strings except `data` in BedrockRedacted, `thought` and
`incomplete`, and the optional String fields. Redacted data must be an array of
unsigned integer Values from 0 through 255; `1.0`, `true` and `-1` are rejected.
Gemini `thought` is required; `incomplete` defaults to false only when missing.
Explicit null is invalid for either boolean.

Part signatures and File filename are optional in map form. In sequence form,
these Option fields have no explicit serde default and therefore require a
position; null supplies None. Only Gemini's final `incomplete` position can be
omitted. These map/sequence differences are retained in the original corpus.

### Duplicate fields and the raw JSON boundary

This API consumes an already materialized Value. Object keys are unique in the
forest and follow its strict decoded UTF-8 ordering. When composed with
`json_forest`, equivalent decoded JSON keys have already used last-wins
replacement before Context conversion. A malformed earlier value is still
rejected by the raw parser before replacement.

This differs from direct `serde_json::from_slice::<Context>`, whose struct
deserializer can reject duplicate known fields before a Value exists. The
implemented composition is raw JSON to Value, then `from_value::<Context>`, then
Context validation. It does not claim direct raw struct-deserialization error
or duplicate-field behavior.

## Errors, profile and atomic publication

| HIA result | Meaning |
| --- | --- |
| `0x80000c01` | Invalid complete Value forest transport |
| `0x80000c02` | Selected node index is outside the admitted forest |
| `0x80000c03` | Original Context schema conversion fails |
| `0x80000c04` | A supplied output extent is too small |
| `0x80000c05` | A private owner allocation fails |
| `0x80000c06` | Descriptor or copied/appended string pool exceeds 1 MiB |
| `0x80000b10`–`0x80000b20` | Original Context policy error, from `validate` only |

Foreign extent, nonempty-null, address-wrap and mutable-overlap guards run
before HIA, with high32 statuses 1–4. Within size/extract, checks run as follows:
complete forest admission; selected index; a private 96-byte state allocation;
complete schema measurement; output profile; caller capacities; publication.
The validation composition first allocates its private 32-byte metadata owner,
then invokes size and extract. An injected first allocation failure there can
therefore precede forest/schema admission.

The output-pool profile counts the whole copied input pool plus appended
redacted bytes. For example, an otherwise valid Context can exceed the output
profile when the input pool already occupies 1 MiB and redacted bytes need to
be appended. The distinct profile status does not describe a serde schema
failure. The bounded ABI also does not establish unbounded original allocation
behavior. Detailed serde error strings and field-level diagnostic order are
not part of this result-code interface.

The measurement walk checks every field and every redacted byte before touching
caller outputs. After all capacities pass, extraction clears only the exact
descriptor prefix, copies the source pool, and repeats the admitted deterministic
walk to emit the view. Immutable inputs and disjoint mutable ranges make this
second pass infallible. Metadata is published last. All failure results preserve
every caller output byte; successful output tails remain unchanged.

Size/extract erase the full private 96-byte state before release. Validate owns
metadata plus exact descriptor/pool buffers, ends all loans, and erases every
owner before release on success, schema/policy refusal or partial allocation
failure. The zero-size dummy owners used by size do not call the allocator in
the pinned backend.

## Qualification and reproduction

All 10 native tests passed without skips. The suite compared 4,225 retained
original observations and made 7,398 fresh calls to the compiled original
oracle. There were 3,173 schema successes and 813 contexts that also passed
policy validation. Typed witnesses preserve every default, Option distinction,
part and role variant, and exact number tags/binary64 bits in arguments and
schemas. The unchanged original crates, rather than a Python schema model,
produce the required witness and acceptance expectations.

The original receipt binds 94 source/manifest files, 146 locked dependencies,
the Rust 1.99.1 compiler, bridge, corpus helpers, artifact, input corpus and
canonical observation digest. The native suite executed 21,951 counted native
calls, plus direct ABI/alignment probes and its isolated allocator process.
Independent typed-transport controls compare against the existing CTX1
constructor and Context validator. Other controls cover every short output
capacity, complete-forest failures, selected child roots, enum/sequence forms,
shared 8 MiB history accounting, exact/oversized output pools, range/alias
guards, unaligned buffers, deterministic generation and mutated evidence.

The original corpus was executed in
[GitHub Actions run 49453436372](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49453436372)
at commit `3fb67dc746b3f78bc74f7dd4fdd197be87553a0c`. Its fixture SHA256 is
`55572a0f1711f12ac6af75ef750d5235f66312defb985772d8bb396f37bcd298`.
A separate reviewer then executed 3,488 additional fresh original comparisons,
including multiple-root child selection, all content-part/role families with
alternative serde forms, and 2,048 mutations. All schema, field and policy
results matched, including 1,500 schema successes and 245 valid Contexts.
The review also checked failure atomicity, source preservation and buffer tails.
Its observation digest is
`b4bc1ac0a0ae05ed7197120e8594946c5d89ef614e5eedd786fbe604a0197f0e`.
These additional comparisons are separate from the 4,225 retained corpus.

The allocator interposer exercised 54 success/refusal paths and all 82 observed
allocation failures. Every returned failure preserved caller outputs; every
allocated owner was released with its full extent zeroed. The observed maximum
was four simultaneously live owners, with zero leaks and zero dirty frees.
The interposer is test-only C and is not linked into production.

```sh
python3 -B hia/services/generate_context_value.py --check
PIPECAT_HEPTA_ROOT=/absolute/Hepta-pinned \
  python3 -B hia/tools/build.py --module services/context_value \
  --module services/context --kind shared --output /absolute/new-context-value-build
PIPECAT_HIA_BUILD_DIR=/absolute/new-context-value-build \
  python3 -B -m unittest discover -s hia/tests -p test_context_value_native.py -v

python3 -B hia/tests/build_context_value_oracle.py \
  --cargo /absolute/rust-1.99.1/bin/cargo \
  --rustc /absolute/rust-1.99.1/bin/rustc \
  --output /absolute/new-context-value-oracle \
  --fixture hia/tests/data/context_value_original.json.gz
```

The oracle builds with offline locked dependencies; `--prefetch` explicitly
allows fetching them before the offline build. Optional
`PIPECAT_CONTEXT_VALUE_ORACLE=/absolute/new-context-value-oracle/libcontext_value_original.so`
adds live original paired calls. Ordinary tests require the retained fixture
and verify its source and observation identities; missing evidence fails.

This closes typed Value extraction and its validation composition within the
documented profile. Provider-body construction, transport ownership, service
lifecycle and complete crate replacement retain their own integration gates.
