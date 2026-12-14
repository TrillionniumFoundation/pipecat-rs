# Native Bedrock ConverseStream decoder

`services/bedrock_stream.hia` implements the complete event and finish
state transitions of `ConverseDecoder` in the original
`rust/crates/pipecat-aws-bedrock/src/protocol.rs`. Its runtime parses CRC-checked
AWS EventStream records, admits JSON values, decodes JSON strings/base64,
maintains content blocks and emits typed event descriptors in direct HIA machine
code. Neither Rust nor Python runs in this production path.

The original ownership types are represented by caller-owned bounded buffers.
Tool arguments remain an admitted raw JSON object, with an explicit empty-object
marker when the original tool input string was empty. This is a representation
boundary, not an implementation of Rust's owned `serde_json::Value` tree,
`String`/`Vec` lifecycle or service `ToolCall` object ownership.

## Actual source ownership and remaining provider work

The relevant original code belongs to **pipecat-aws-bedrock**:

| Original entry | Native status in this component |
|---|---|
| `protocol::ConverseDecoder::new/event/finish` | Implemented within the buffer profile below, including all supported event and block variants and error ordering |
| `pipecat_aws_common::eventstream::decode` | Composed from the already-qualified native AWS EventStream module |
| `client::run_stream` | Complete-record semantics are available in this ABI; the original client route still calls Rust. Network chunk accumulation, prelude staging, total response byte accounting, idle timeout and channel sends remain outside |
| `client::converse` | Separate non-streaming response path; selects the first nonempty text string under `/output/message/content`, with its own output limit. Not replaced here |
| `adapter::prepare` and helpers | Outgoing context/settings/media/tool/schema conversion, not the response decoder. Not replaced here |
| `processor` | Service/frame mapping, interrupted-history retention, context commits and no-operation tool policy remain separate |
| HTTP/TLS, credentials, actual AWS calls | Outside this component |

A transport must supply one complete EventStream record per event call. The
frozen native prelude validator and complete-record codec can support a future
chunk accumulator; this module does not equate an HTTP chunk with a complete
record. At clean transport EOF call finish. A partial wire record at EOF must
be rejected by the transport before finish, as in the original client.

## Composed dependencies and qualification boundary

The ABI manifest directly depends on:

- `protocol/aws_eventstream` for framing, CRC, header admission and payload spans;
- `protocol/base64` for strict STANDARD base64 decoding;
- `protocol/json_access` and `protocol/json_string` for semantic object access,
  exact integer extraction and Unicode string decoding.

The transitive closure also contains `protocol/json_value`,
`protocol/json` and `protocol/utf8`. JSON admission uses the pinned
serde_json 1.0.151 Value semantics qualified by those modules: strict UTF-8,
surrogate pairing, numeric range admission, the original nesting bound,
last decoded key wins, and exact `as_u64` distinctions. Lexical JSON
admission alone is not used as a substitute for Value admission. Ignored fields
and overwritten duplicate values are still fully parsed and admitted.

The module adds 27 HIA functions and 4,383 source lines. The complete closure
has 116 functions, below the pinned compiler's 128-function limit; no toolchain
limit was increased. Source-line and aggregate byte counts are recorded by the
build/export receipt. Native temporary owners and borrowed buffers use the
locked compiler's direct backend, not a host parser callback.

Each borrowed extent is limited to **1 MiB**. The original defaults allow larger
events/output (4 MiB and 8 MiB respectively); those larger extents are not
qualified by this ABI. The configured original limits are still retained as
uint64 values and enforced exactly for inputs and retained content that fit the
profile. Physical caller-pool exhaustion is a retryable resource result, distinct
from the original configured output-limit error.

## Logical exports

| Export | Logical parameters | Core success |
|---|---|---|
| `pc_bedrock_stream_init` | state mutbuf, retained mutbuf, max_event u64, max_output u64 | 0 |
| `pc_bedrock_stream_event` | state mutbuf, retained mutbuf, complete_record readbuf, event_meta mutbuf, event_data mutbuf | Event count 0–2 |
| `pc_bedrock_stream_finish` | state mutbuf, retained mutbuf, event_meta mutbuf, event_data mutbuf | 1 |

A logical borrowed buffer expands to `(pointer, uint64_length)`. Borrowed
exports return a uint64: high32 is the foreign-buffer status, low32 the Core
result. Check high32 first:

| High32 | Meaning |
|---:|---|
| 0 | HIA function ran |
| 1 | An extent exceeds 1 MiB |
| 2 | A nonempty extent has a null pointer |
| 3 | Pointer plus extent wraps |
| 4 | A mutable extent overlaps another nonempty range |

The caller supplies live allocations, keeps the input immutable during a call,
and serializes calls on each decoder instance. Pointer arithmetic guards do
not establish allocation provenance or thread synchronization. No caller
pointer is retained in the state.

State needs at least **33,024 bytes**. Init clears exactly that state prefix and
the entire retained buffer, preserving extra state capacity. It accepts both
configured limits equal to zero, as the original constructor does. Reinitializing
is the explicit reset operation and clears retained bytes.

State and retained storage are opaque between calls: only this module may
modify them. Copying or moving an intact state/pool pair is permitted when no
call is active. A pool may be replaced by a larger buffer containing its
unchanged used prefix; the header's used count remains authoritative. The
implementation checks structural state bounds and length sums before reading
stored spans. These checks do not authenticate caller-created bytes as a
previous valid decoder history.

## Core errors and transaction semantics

| Low32 | Meaning |
|---|---|
| `0x80000101` | Event/finish invalid or short opaque state, or inconsistent stored span/length |
| `0x80000102` | Insufficient init state, retained, event metadata or event data capacity |
| `0x80000103` | Native temporary allocation failed |
| `0x80000201` | Original invalid sequence/payload protocol error |
| `0x80000202` | Original configured retained-output limit exceeded |
| `0x80000203` | Original tool blocks versus tool_use finish-reason mismatch |
| `0x80000301` | Original unsupported stream event |
| `0x80000302` | Original unsupported output content variant |
| `0x80000400` | Provider BedrockException |
| `0x80000401` | Provider validationException |
| `0x80000402` | Provider throttlingException |
| `0x80000403` | Provider serviceUnavailableException |
| `0x80000404` | Provider modelStreamErrorException |
| `0x80000405` | Provider internalServerException |

The provider error message is the original fixed "Bedrock rejected the stream".
The numeric error mapping in the test-only Rust bridge preserves the specific
original error variants; the retained fixture also preserves their exact text.

Calls stage state and retained bytes in temporary native owners. All semantic
checks and output capacity checks complete before committing caller outputs.

- Foreign ABI errors, invalid-state errors, capacity errors and allocation errors
  preserve every caller byte. A caller can enlarge capacity and retry the same
  event or finish operation.
- An original semantic **event** error leaves event outputs and retained bytes
  unchanged and sets only the caller's poison flag. This preserves the original
  externally observable behavior: its partial internal mutations become
  inaccessible after poisoning.
- Finish before stop, finish with pending content, and finish on an already
  poisoned state return the generic protocol error. They do not newly poison
  a live decoder, matching the original early-return behavior.
- Finish after a stop consumes the completion. A tool/reason mismatch poisons
  the state. Successful finish emits all closed blocks, then clears the used
  retained prefix, slot table and stop-reason bytes and marks the state terminal.
- Successful event/output writes preserve unused output capacity and state
  suffixes. Capacity rejection never advances content_seen, pending blocks,
  closed blocks, metadata status or stop reason.

A semantic event error is terminal. Discard/reset the instance after that result;
retrying it produces the original generic protocol error. Resource results
leave the instance retryable. Pool growth above 1 MiB requires a different
qualified profile; repeatedly retrying at this profile's maximum cannot solve
physical exhaustion.

Every used temporary allocation is cleared and freed on success and failure.
Allocator interception qualifies owner cleanup for the exercised paths. It does
not qualify constant-time execution, secret stack/register erasure, allocator
metadata erasure, crash-time cleanup or process-level memory isolation.

## Preserved decoder behavior

**Wire and envelope.** The complete AWS EventStream codec runs before application
dispatch. An exception/error message is classified from the String
`:exception-type` header, falling back to the String `:error-code`
header only when the former is absent or not a String. A present empty
exception type overrides that fallback. Exception payloads need not be JSON.
Normal messages require message-type event, content-type application/json and
an event-type String; their entire payload must be an admitted JSON object.

**Sequence.** A single messageStart with role assistant is required before
content operations. Indices use the exact JSON u64 representation, fit u32 and
are below 1024. A block can start explicitly with an empty object or a tool
identity, or implicitly from a delta. Closed indices cannot receive more
deltas. The first contentBlockStart/contentBlockDelta emits ContentStarted
exactly once on success, including an empty text delta.

**Text and tools.** Text emits every delta, including empty strings. Tool IDs
and names are nonempty, at most 256 UTF-8 bytes, and reject Rust's control or
Unicode whitespace characters. IDs remain unique across pending and closed
blocks. Tool input fragments concatenate exactly; at block stop the complete
input must be a JSON object, with empty input interpreted as an empty object.
Duplicate JSON keys follow the qualified Value last-key rule. A tool block is
not executed by this decoder.

**Reasoning.** Text and signatures are accumulated separately. Text after a
nonempty signature is rejected before charging its bytes. An empty signature
does not lock out text. Accumulated signature bytes have the original 1 MiB
bound. Redacted data uses strict STANDARD base64; its decoded bytes are charged
and retained, and a redacted block may not close while empty. Reasoning,
redacted, tool and plain text block kinds cannot be mixed.

**Retained accounting.** The cumulative original counter charges tool identity
and name bytes, tool JSON input bytes, text and reasoning UTF-8 bytes, signature
bytes and decoded redacted bytes. Wire JSON quoting, base64 expansion and output
descriptor bytes are not charged. Content closure does not release that charge.
Charge-before-type-error ordering is retained for text, tool input and redacted
deltas; reasoning type/signature checks have their original earlier precedence.

**Checkpoints.** Closing a block examines the contiguous closed prefix from
index zero. If that prefix contains signed reasoning or a redacted block, the
entire prefix is emitted in ascending index order. Closing a later index does
not bypass a gap. Other block closures emit no checkpoint.

**Stop and finish.** MessageStop requires no pending blocks and no gaps in the
closed index sequence. The exact finish mapping is:

| Original stopReason | Output tag |
|---|---:|
| end_turn, stop_sequence | 1 Stop |
| tool_use | 2 ToolCalls |
| max_tokens, model_context_window_exceeded | 3 Length |
| guardrail_intervened, content_filtered | 4 ContentFilter |
| Any other string of at most 128 UTF-8 bytes, including empty | 5 Other |
| malformed_tool_use, malformed_model_output, or an unrecognized string longer than 128 bytes | Protocol error |

Finish verifies that the presence of any tool block equals reason ToolCalls.
Metadata is optional before finish; a stopped stream with no blocks may finish
normally with Stop.

**Usage.** Metadata is admitted at most once and only after messageStop. A
missing usage field is valid. Present usage requires inputTokens/outputTokens
as exact u64 values. Optional cacheReadInputTokens/cacheWriteInputTokens preserve
absent versus present zero; present null is invalid. Total is saturating u64
addition of all four values. Usage is emitted only when total is nonzero.
Reasoning token count remains absent, as in the original.

## Event output schema

All integers are little-endian. Offsets are bytes from the start of
`event_data`; text fields are decoded UTF-8, not JSON-quoted strings.
Read only the published metadata/data prefixes after success.

The fixed metadata header is 160 bytes:

| Offset | Type | Meaning |
|---:|---|---|
| 0 | u32 | Schema version 1 |
| 4 | u32 | Event count, 0–2 |
| 8 | u32 | Total block descriptor count, 0–1024 |
| 12 | u32 | Published event_data bytes |
| 16 | u32 | Completion reason tag, 0 unless Completed |
| 20 | u32 | Other reason byte length, 0 unless tag 5 |
| 24, 28 | u32 | Reserved zero |
| 32–159 | bytes | Other reason bytes followed by zero padding |

There follow event_count rows of 64 bytes each:

| Offset within row | Type | Meaning |
|---:|---|---|
| 0 | u32 | Kind: 1 Started, 2 ContentStarted, 3 TextDelta, 4 ThoughtDelta, 5 Checkpoint, 6 Usage, 7 Completed |
| 4 | u32 | Usage flags: bit 0 cache-read present, bit 1 cache-write present; zero for other events |
| 8, 12 | u32 pair | Data offset and byte length for TextDelta/ThoughtDelta |
| 16, 20 | u32 pair | First block descriptor index and count for Checkpoint/Completed |
| 24 | u64 | Prompt tokens for Usage |
| 32 | u64 | Completion tokens for Usage |
| 40 | u64 | Saturating total tokens for Usage |
| 48 | u64 | Cache-read tokens, presence from flag bit 0 |
| 56 | u64 | Cache-write tokens, presence from flag bit 1 |

Unused row fields are zero. An event call producing no events still publishes
the 160-byte header with zero counts. There is no success result that leaves
the output schema implicit.

After those event rows follow block_count rows of 32 bytes:

| Offset within row | Type | Meaning |
|---:|---|---|
| 0 | u32 | Kind: 1 Text, 2 Reasoning, 3 Redacted, 4 Tool |
| 4 | u32 | Reasoning bit 0: nonempty signature present; Tool bit 1: implicit empty arguments object |
| 8, 12 | u32 pair | Field A offset/length |
| 16, 20 | u32 pair | Field B offset/length |
| 24, 28 | u32 pair | Field C offset/length |

| Block kind | Field A | Field B | Field C |
|---|---|---|---|
| Text | Text UTF-8 | Empty | Empty |
| Reasoning | Thought text UTF-8 | Signature UTF-8, optional by flag | Empty |
| Redacted | Binary decoded bytes | Empty | Empty |
| Tool | Tool ID UTF-8 | Tool name UTF-8 | Complete admitted raw input JSON object, or empty when the implicit-object flag is set |

Tool field C may preserve surrounding JSON whitespace, duplicate keys and
numeric lexical spellings. Its semantic Value was admitted natively before
closure. A consumer may compose the frozen native JSON accessors to read that
object without a host parser. Normalized JSON serialization and creation of an
owned application Value are separate operations.

Maximum metadata capacity is `160 + 2*64 + 1024*32 = 33056` bytes.
Maximum data capacity is the retained-pool capacity. Completion reason bytes
live in the fixed metadata header so a full 1 MiB retained block can still be
published within the 1 MiB event_data bound. Callers can use these maxima or
retry a capacity result with larger outputs; no separate measure call is needed.

## Opaque state layout and implementation costs

The fixed state prefix consists of a 256-byte header and 1024 32-byte slots.
This layout is documented for ABI review and diagnostics; callers must not edit
fields to manufacture state transitions.

| Header offset | Type | Meaning |
|---:|---|---|
| 0, 4 | u32 | Magic 0x31534342 and state version 1 |
| 8 | u32 | Flags: started 1, content_seen 2, metadata 4, poisoned 8 |
| 12 | u32 | Stored stop reason tag, 0 until stopped |
| 16, 24 | u64 | Original configured max_event and max_output |
| 32, 36 | u32 | Used retained bytes and Other reason byte count |
| 40–127 | bytes | Reserved |
| 128–255 | bytes | Other reason UTF-8 plus zero padding |

A slot at `256 + index*32` has phase u32 at 0 (unused/pending/closed as
0/1/2), kind u32 at 4 (empty/text/reasoning/redacted/tool as 0/1/2/3/4), then three
u32 offset/length pairs at 8/16/24. Stored spans address the retained buffer.

The retained pool is packed without fragment descriptors. Appending to an
existing field moves its later bytes and updates affected spans across the
fixed slot table. Event transactions copy the state and used retained prefix;
temporary native memory is bounded by those capacities, record-derived decoded
strings/keys, a 6176-byte EventStream/JSON metadata workspace and a 96-byte
action workspace. Work is linear in the retained bytes plus the fixed 1024-slot
table per append/transaction; it is not a zero-copy transport API.

## Evidence and reproduction

The original Rust oracle imports the complete unchanged
`pipecat-aws-bedrock` and `pipecat-services` crates and directly calls
the public ConverseDecoder. It does not replace its source with a Python
reference or an independently rewritten Rust state machine. All original
crate source files, the workspace manifest/lock, bridge, resolved dependencies,
compiler version, artifact and exact input/output transcripts are bound by the
retained receipt.

The qualification fixture contains **554 complete traces and 5,606 original
event/finish calls**. It retains all samples, including every step after errors.
The compact archive is deterministic gzip with mtime zero and empty filename;
the builder preserves the exact original stdout in addition to parsed results
so float serialization does not weaken transcript verification.

The 10 native tests pass with zero skips. Coverage includes all output variants,
all original error classes, CRC/header failures, malformed and duplicate-key
JSON, usage u64/type/saturation cases, Unicode identity classification,
interleaved tool/reasoning/text storage, checkpoint prefix gaps, all 1024 block
indices, zero limits, a full 1 MiB retained output and the exact signature bound.
Additional ABI tests check output and pool backpressure/retry, source/canary
preservation, terminal versus retryable finish errors, state corruption, foreign
extent/null/wrap/overlap guards and deterministic native build claims.
A test-only allocator interposer sweeps every allocation point on 15 successful
or rejecting paths, verifying unchanged caller bytes after allocation failure
and zero live/dirty-freed temporary owners.

Build and run, with separate output and temporary directories:

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
python3 -B hia/tools/build.py \
  --hepta /absolute/path/to/Hepta-pinned \
  --module services/bedrock_stream \
  --output /absolute/path/to/stream-build

PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
PIPECAT_HIA_BUILD_DIR=/absolute/path/to/stream-build \
TMPDIR=/absolute/path/to/tmp \
python3 -B -m unittest discover -s hia/tests -p test_bedrock_stream_native.py -v
```

To rebuild the full original oracle, use the original workspace's exact locked
dependencies and Rust 1.99.1, with no network activity required after the Cargo
cache has been populated:

```sh
TMPDIR=/absolute/path/to/tmp \
python3 -B hia/tests/build_bedrock_stream_oracle.py \
  --output /absolute/path/to/new-original-oracle \
  --cargo /absolute/path/to/cargo \
  --rustc /absolute/path/to/rustc
```

`--target-cache` may point at an earlier compatible test-only Cargo target
directory. The builder copies it into the new oracle directory before building;
it does not mutate that earlier oracle. Every resolved package is checked
against the original Cargo.lock by name, version, source and checksum.
