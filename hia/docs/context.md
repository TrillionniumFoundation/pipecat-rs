# Native typed Context validation

`services/context` implements the ordered `Context::validate` policy from the
unchanged [original service source](../../rust/crates/pipecat-services/src/context.rs).
All twelve `ContentPart` variants, five roles, optional fields, tool calls,
definitions and tool choices have an explicit borrowed representation. Tool
arguments and schemas refer to the shared [typed Value forest](value_forest.md).
The native function performs no allocation and does not mutate any input.

This is a synchronous validation boundary. It does not deserialize JSON into
Context, produce provider request bodies, acquire HTTP responses, create Rust
objects, own persistent messages, or implement the asynchronous service. The
ordinary build remains hosted; the emitted validation algorithm is direct HIA
machine code. No complete crate or whole-application replacement is claimed.

## Entry and ownership

```text
pc_context_validate(descriptors: readbuf, strings: readbuf,
                    values: readbuf, value_strings: readbuf) -> u32
```

The foreign ABI uses a pointer and unsigned 64-bit length for each of these
four buffers. As for other borrowed exports, its physical return is a `u64`:
the high 32 bits hold ABI status and the low 32 bits hold the result below.
Each range is at most 1 MiB. Nonempty null, address wrap and excessive extents
are rejected by the foreign wrapper. Read-only ranges may alias. Callers must
supply live allocations and keep every referenced byte immutable for the whole
call. Range checks do not authenticate a pointer or its producer.

Success is zero. Descriptor admission uses `0x80000b01`; complete Value forest
admission uses `0x80000b02`. The header is checked first, followed by the entire
forest, message rows, part rows, call rows and tool rows. Semantic validation
starts only after all these type/layout checks succeed. Invalid UTF-8, a
malformed forest or an invalid row is outside the domain of a valid Rust typed
Context and is not assigned a fabricated original `ServiceError`.

The two string pools are separate. `strings` carries Context fields and opaque
redacted bytes; `value_strings` belongs to the Value forest. Ranges may repeat
or overlap. Unreferenced pool bytes are allowed and need not be UTF-8. Every
referenced Rust String is checked as UTF-8. Bedrock redacted data is opaque.

## CTX1 descriptor layout

All descriptor words are unsigned little-endian `u32`. The buffer contains one
64-byte header, followed by all message rows, all part rows, all call rows and
all tool rows, in that order. Its length must match this layout exactly. There
is no alignment requirement, padding between tables, pointer field, or trailing
data. Counts and extent arithmetic use native `u64` before any table access.

| Header byte offset | Meaning |
|---:|---|
| 0 | Magic `0x31585443`, bytes `CTX1` |
| 4, 8, 12, 16 | Message, part, call and tool counts |
| 20 | Tools present: 0 = None, 1 = Some; None requires zero tools |
| 24 | Tool choice: 0 = None, 1 = Auto, 2 = None variant, 3 = Required, 4 = Function |
| 28, 32 | Forced-function name offset/length; zero unless choice is 4 |
| 36–63 | Reserved zero words |

Every message row occupies 64 bytes:

| Row byte offset | Meaning |
|---:|---|
| 0 | Role: 0 system, 1 developer, 2 user, 3 assistant, 4 tool |
| 4 | Content: 0 None, 1 Text, 2 Parts |
| 8, 12 | Text offset/length; zero unless content is Text |
| 16, 20 | First part index and part count |
| 24, 28 | First call index and call count |
| 32, 36, 40 | `tool_call_id` present flag, offset, length |
| 44, 48, 52 | Message name present flag, offset, length |
| 56, 60 | Reserved zero words |

Message rows partition both the part and call tables in message order without
gaps, sharing or orphan rows. The first message starts both partitions at zero.
Each following start equals the previous start plus count, including empty
partitions. Content None/Text requires zero parts. Optional flags are exactly
zero or one; absent strings require zero offset and length. A present empty
String is distinct from an absent String.

Every part row occupies 48 bytes: kind at 0, flags at 4, string/range A at
8/12, B at 16/20, C at 24/28, and four reserved zero words at 32–47.

| Kind | Variant | A | B | C | Legal flags |
|---:|---|---|---|---|---|
| 0 | BedrockReasoning | text | optional signature | unused | bit 0: signature present |
| 1 | BedrockRedacted | opaque data | unused | unused | zero |
| 2 | GeminiText | text | optional signature | unused | bit 0: signature, bit 1: thought, bit 2: incomplete |
| 3 | GeminiToolMetadata | tool_call_id | optional signature | unused | bit 0: signature present |
| 4 | Text | text | unused | unused | zero |
| 5 | ImageUrl | url | unused | unused | zero |
| 6 | ImageUrlDetailed | url | detail | unused | zero |
| 7 | InputAudio | data | format | unused | zero |
| 8 | File | data | mime_type | optional filename | bit 0: filename present |
| 9 | Thinking | text | optional signature | unused | bit 0: signature present |
| 10 | Refusal | text | unused | unused | zero |
| 11 | InlineData | mime_type | data | unused | zero |

Unused and absent ranges must be zero. Other flag bits are invalid. Every
required String may be empty at the type boundary; original policy determines
whether a particular empty field is semantically allowed.

Call and tool rows each occupy 32 bytes. Their words 0/4 and 8/12 are the first
and second String offset/length pairs. A call stores id and name; a tool stores
name and description. Offset 16 stores a Value node index for call arguments
or tool parameters. Offsets 20–31 must be zero. An index may select any admitted
subtree, including a child of another Value: the selected subtree becomes the
entire argument/schema value, so its former parent/key does not contribute to
Context semantics. Every root and unused row in the supplied forest is still
validated before any selected value is consumed.

## Original behavior and error order

Semantic results map to the original `InvalidRequest` strings:

| Result | Original error |
|---|---|
| `0x80000b10` | invalid Bedrock reasoning role or signature |
| `0x80000b11` | invalid Bedrock redacted content |
| `0x80000b12` | Bedrock history exceeds limit |
| `0x80000b13` | ambiguous or incomplete Gemini text Part |
| `0x80000b14` | unowned or duplicate Gemini tool bookmark |
| `0x80000b15` | Gemini tool history exceeds nesting limit |
| `0x80000b16` | invalid Gemini history signature or role |
| `0x80000b17` | Gemini history exceeds size limit |
| `0x80000b18` | invalid or oversized thinking signature |
| `0x80000b19` | signed thinking history exceeds size limit |
| `0x80000b1a` | thinking and refusal parts require assistant role |
| `0x80000b1b` | input audio requires user role |
| `0x80000b1c` | tool result requires tool_call_id |
| `0x80000b1d` | tool calls require assistant role |
| `0x80000b1e` | tool calls require id, name and object arguments |
| `0x80000b1f` | duplicate tool call id |
| `0x80000b20` | tools require unique names and object schemas |

The module walks messages and parts in source order. Bedrock checks precede
Gemini checks, which precede Thinking and audio-role checks. Message-level
tool-result/call-role checks follow its parts; call id/name/object checks precede
global duplicate-id detection. Tool-definition checks follow all messages.
The first failing original rule is returned, including cases with multiple
independent failures.

Gemini tool metadata requires exactly one part and exactly one matching call.
That cardinality also makes a separate duplicate-bookmark set unnecessary.
Its argument accounting uses the actual original x86-64 Value size of 32 bytes,
adds String bytes and object-key bytes, and checks depth before visiting each
value. Depth 128 is admitted; depth 129 fails. The native traversal uses parent
indices and preserves the original recursive enter/return order. In particular,
history size is checked after each value returns, so a deep-descendant failure
may precede an already exceeded count in an unfinished container. Original
full-crate controls cover both orders.

All signed-history kinds share one 8 MiB counter across messages. Repeated
borrowed ranges are charged for every original String/Vec occurrence, so the
1 MiB per-buffer profile does not prevent testing the full history boundary.
Signature lengths are bounded by the original 1 MiB limit; a larger individual
signature is outside this borrowed profile and fails range admission. Within
the finite table/string profile the accumulated byte count cannot overflow
`u64`, so ordinary addition has the same result as the original saturating
addition.

The validator intentionally preserves original permissiveness: it does not
require tool-result IDs to refer to earlier calls, validate URLs/base64/MIME,
apply a call-argument nesting limit without a Gemini bookmark, or resolve a
forced tool choice. Those are not rules of `Context::validate`.

## Qualification and reproduction

Eight actual native tests passed with no skips. The mandatory corpus records
2,876 independently executed original Context calls. A fresh library built
from complete, unchanged `pipecat-services` and `pipecat-core` crates under
Rust 1.99.1 matched all 2,876 cases again in the native test run. Its receipt
binds 94 original source/manifest files and the 146 resolved dependencies to
the repository lock, plus compiler, bridge, builder and artifact identities.
The test bridge constructs real original typed Context/Value objects from the
borrowed input; it does not reimplement `validate` or its argument accounting.

The cases exercise every original semantic error, first-error combinations,
all part/role/Option combinations, exact signature/history limits, depth
128/129, duplicate identities, Unicode, 257 distinct calls and 2,048 generated
contexts. Separate native tests execute every descriptor truncation on a mixed
layout, malformed partitions/fields/flags, complete forest admission, borrowed
guards, permitted aliasing, unaligned ranges, and all four table families at
the exact 1 MiB descriptor limit. Every call checks input bytes and canaries.
The emitted library has no allocator import, so no allocation-failure behavior
is invented for this allocation-free module.

```sh
python3 -B hia/services/generate_context.py --check
python3 -B hia/tools/build.py --hepta /absolute/Hepta-pinned \
  --module services/context --output /absolute/context-native
PIPECAT_HIA_BUILD_DIR=/absolute/context-native \
python3 -B -m unittest discover -s hia/tests -p test_context_native.py -v

python3 -B hia/tests/build_context_oracle.py --output /absolute/context-original \
  --cargo /absolute/rust-1.99.1/bin/cargo --rustc /absolute/rust-1.99.1/bin/rustc
python3 -B hia/tests/generate_context_original.py \
  --oracle /absolute/context-original/libcontext_original.so
PIPECAT_HIA_BUILD_DIR=/absolute/context-native \
PIPECAT_CONTEXT_ORACLE=/absolute/context-original/libcontext_original.so \
python3 -B -m unittest discover -s hia/tests -p test_context_native.py -v
```

The oracle is an offline development/test dependency, never a production
dependency. The retained fixture runs in ordinary CI without a Rust compiler.
The descriptor's canonical partitioning is a type-view contract, not evidence
that a caller possesses an owned Context or that these bytes remain immutable
after return. Duplicate-id/name checks compare earlier rows directly; worst-case
work is quadratic in those table counts. No throughput, constant-time, network,
provider-session or production-service qualification is implied.
