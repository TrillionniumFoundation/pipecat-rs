# Native Bedrock provider body construction

`services/bedrock_body` constructs the actual Bedrock Converse request body as
the canonical typed Value forest. It covers body preparation in the unchanged
`rust/crates/pipecat-aws-bedrock/src/adapter.rs`, including S3 media, and reports
the resolved model and `noop_tool`. A separate `protocol/value_json` invocation
produces the exact provider JSON bytes. Both public operations are direct HIA
machine code; `services/generate_bedrock_body.py` emits their HIA and ABI files.

## Required preparation sequence

The input is **typed Context plus an already resolved BedrockSettings
descriptor**. Preserve the original preparation order:

1. When starting with an untyped Value, use `services/completion_request_value`
   and `services/context_value` to produce settings fields and CTX1 descriptors.
2. Run `pc_context_validate` before settings resolution.
3. Run `pc_bedrock_settings_resolve` against the same immutable Value forest and
   Value string pool, retaining its successful 64-byte result.
4. Call `pc_bedrock_body_size` and `pc_bedrock_body_write` with that result and
   those same Values.
5. Run `pc_value_json_size` and `pc_value_json_write` on the returned body root.

The body operation revalidates Context and checks resolved descriptor
transport safety. It does **not** repeat settings resolution or authenticate
the origin of the descriptor. Its checks do not reproduce the raw model
identifier policy, every stop-sequence policy, or derivation of the trailing
User flag. A transport-valid fabricated descriptor can therefore be accepted
without being a possible successful resolver result. Applications must follow
the sequence above. This is not a single raw JSON `prepare` export or an HTTP
client.

The pinned native build has 128 functions, 14,649 source lines, and 607,665
source bytes. This module contributes 25 functions and 3,957 lines. All request
parsing, settings resolution, body construction, and serialization cannot be
combined into this one compilation boundary; the separate native stages are
tested together.

## Borrowed ABI

```text
pc_bedrock_body_size(
    context: readbuf, context_strings: readbuf,
    values: readbuf, value_strings: readbuf,
    resolved_settings: readbuf, streaming: u32,
    metadata: mutbuf) -> u32

pc_bedrock_body_write(
    context: readbuf, context_strings: readbuf,
    values: readbuf, value_strings: readbuf,
    resolved_settings: readbuf, streaming: u32,
    output_nodes: mutbuf, output_strings: mutbuf,
    metadata: mutbuf) -> u32
```

Buffers become pointer/length pairs at the C boundary. Context uses
`context.md`'s CTX1 layout; Values use `value_forest.md`. Tool arguments and
schemas retain their input node indices. `resolved_settings` is exactly the
64-byte successful result documented in `bedrock_settings.md`; its string and
Value references address the supplied `value_strings` and `values`.
`streaming` must be 0 or 1.

Success is zero and publishes 32 metadata bytes, eight little-endian `u32`s:

| Offset | Meaning |
| --- | --- |
| 0 | Output node count |
| 4 | Output node bytes, count multiplied by 48 |
| 8 | Output string-pool bytes |
| 12 | Body root index, always 0 |
| 16 | Resolved model offset in the output string pool |
| 20 | Resolved model byte length |
| 24 | `noop_tool`, 0 or 1 |
| 28 | Supplied streaming value |

The body is the sole forest root. The model is reported separately and is not
inserted as a body property. Exact integer tags and binary64 bits, including
signed zero, are retained. Object keys are strictly sorted by decoded UTF-8
bytes.

Each foreign buffer is at most 1 MiB. The borrowed wrapper returns a `u64`: its
high 32 bits contain the shared ABI range/null/wrap/alias status, and the low
32 bits contain the Core result. Immutable ranges may overlap. Mutable ranges
must not overlap each other or an immutable range. Valid unaligned buffers are
supported.

## Semantics and original error order

The first System message is removed only when another message follows. A
nonempty resolved system instruction takes precedence. Otherwise that first
System message supplies raw text or Text parts joined with single spaces;
non-Text parts fail. Ordinary Assistant roles remain Assistant and the other
roles become User; adjacent equal mapped roles merge. The resolved turn flag
adds the original `"."` trailing User content when needed.

Original parts are converted in order before applying the Tool-role text
requirement or the non-User media restriction. MIME precedes S3 URI or strict
base64 validation; image data-URL prefix/head checks precede MIME lookup.
After conversion, a sole Image, Document, or Video moves before the first
Text part, in that successive order. A repeated kind is not moved. Empty
ordinary text/content uses `"(empty)"`; reasoning and system text retain their
raw bytes.

Tool text is parsed by the native default-serde JSON forest parser. Valid
objects become `json` tool-result blocks. Non-objects and original parse
failures remain ordinary text, preserving duplicate decoded keys, number
tags/bits, Unicode escapes, and the original parse-depth behavior. Existing
tool arguments, tool schemas, and additional fields are copied directly from
the admitted Value forest without numeric serialization/reparse.

Streaming retains definitions, ToolChoice variants, original `no_operation`
placeholder behavior, forced-name validation, latency, and cache points.
Non-streaming retains the original omission of those streaming-only fields.
Inference configuration, additional fields, effort, reasoning, redacted bytes,
and system content retain their independent original conditions.

S3 admission calls `pc_bedrock_s3_uri_validate` after MIME validation. Successful
URI bytes are preserved exactly, not replaced with a normalized URL. That
module is independently compared against the original pinned `url` crate.
There is no remaining S3 profile-refusal path.

## Bounds and profile refusals

Outputs have at most 21,845 48-byte rows and 1 MiB of string storage. The pool
starts with a 607-byte literal table, then retains both complete input pools.
If either input pool is a byte prefix of the other, their storage overlaps and
the longer supplies their union; otherwise both are copied. Existing string
references remain shared. Generated document names, joined System text,
redacted base64, and parsed Tool-object strings append storage. Unused input
pool bytes still count toward this explicit bound.

A valid object in Tool text also has `json_forest.md`'s independent 32,768-token
and retained-row/storage profile. Complete original JSON admission precedes
that profile: malformed text with a large valid token prefix still falls back
to ordinary text. A valid object outside the supported profile returns body
`LIMIT`; it is never silently truncated or described as an original invalid
request. This profile refusal may precede an error in a later message.

The exact original 20 MiB decoded-media predicate is represented, but inputs
near that bound cannot enter a 1 MiB borrowed buffer. The separate serializer
has its own output bound: a legal forest can require more than 1 MiB of escaped
JSON. Its refusal must be propagated. Two original 65,535/65,536-byte redacted
fixtures enter directly as CTX1 opaque bytes; a raw Value array for them would
exceed the independent intermediate JSON/forest profile.

## Core errors and output atomicity

| Result | Meaning |
| --- | --- |
| `0x80001001` | Malformed resolved descriptor or invalid streaming value |
| `0x80001002` | Insufficient output capacity |
| `0x80001003` | Checked private allocation failure |
| `0x80001004` | Explicit output or embedded JSON profile refusal |
| `0x80001010` | Original unsupported MIME type |
| `0x80001011` | Original invalid S3 URI |
| `0x80001012` | Original invalid strict base64 content |
| `0x80001013` | Original media-size failure |
| `0x80001014` | Original image requires inline data URL |
| `0x80001015` | Original invalid image data-URL head |
| `0x80001016` | Original unsupported foreign reasoning history |
| `0x80001017` | Original unsupported content part |
| `0x80001018` | Original Tool content requires text |
| `0x80001019` | Original media requires User role |
| `0x8000101a` | Original special System content requires Text |
| `0x8000101b` | Original no conversation message |
| `0x8000101c` | Original unknown forced tool |

Context layout, forest, and semantic errors are forwarded as documented in
`context.md`. `0x80001005` is reserved and is not emitted. Body errors use a
range distinct from request-schema and S3-validator results.

Both exports preserve all caller output bytes on every failure. Semantic
measurement precedes final profile and capacity checks. Write then constructs
complete nodes and strings in private owners: embedded object parsing and
redacted encoding can still allocate in this pass. Only after it succeeds are
nodes and strings copied to caller buffers, with metadata published last.
Success preserves every output tail. All private owners, including raw Tool
text, parsed objects, redacted bytes, state, and staged outputs, are fully
zeroed before release on both success and failure.

## Original evidence and reproduction

The source-bound fixture `tests/data/bedrock_body_original.json.gz` has SHA-256
`9d05bf742401f9be5776b4647d1b24e559af5ce73d40a59ee2caa1e13185f111`.
Its test-only bridge calls the unchanged full original
`pipecat_aws_bedrock::adapter::prepare`, retaining typed Values and bytes from
the actual original serializer. The receipt binds original sources, locked
dependencies, bridge, builder, input cases, execution counts, and observation
digest. Its 2,762 cases comprise 1,314 prepared results and 1,448 original
errors, with no input-conversion error substituted for preparation.

Qualification with the pinned native compiler and genuine Rust 1.99.1 oracle
passed **8 tests**: 2,762 retained paired cases, 5,528 fresh original prepare
calls, and 22,564 counted native calls. The chain starts with native raw JSON
and request/Context schema extraction for 2,760 cases, plus typed opaque-byte
CTX1 for the two large redacted cases. Every prepared model, typed body
tag/bit, exact original JSON byte, and noop flag matches. Errors match in the
original Context/settings/body order.

The allocation sweep covers 100 success, semantic-error, malformed-input,
profile, and capacity paths, forcing all 334 observed allocation failures.
It measured a maximum of 12 live private owners, zero live owners at return,
and zero nonzero bytes at any free. Controls also cover metadata capacities
0–31, short node/string capacities, tails/canaries, unaligned buffers, foreign
range/alias guards, exact 1 MiB pool storage, node-bound transition, and
embedded-JSON syntax-versus-profile behavior. Evidence mutation controls
reject changed observations, call counts, and source identities. Independent
read-only review found no body algorithm or ownership defect and confirmed
the resolved-input precondition above.

```sh
python3 -B hia/services/generate_bedrock_body.py --check
PIPECAT_HEPTA_ROOT=/path/to/pinned/hepta python3 -B hia/tools/build.py \
  --module services/bedrock_body --module services/bedrock_settings \
  --module services/context --module services/context_value \
  --module services/completion_request_value --module protocol/json_forest \
  --module protocol/value_json --kind shared --output /tmp/body-native --jobs 1
cd hia/tests
PIPECAT_HIA_BUILD_DIR=/tmp/body-native \
  PIPECAT_BEDROCK_BODY_ORACLE=/path/to/libbedrock_body_original.so \
  python3 -B -m unittest test_bedrock_body_native -v
```

Live replay requires the matching original build receipt next to its shared
object and verifies the binary hash. Without that optional setting, the
source-bound retained corpus still runs. The optional local environment
`PIPECAT_BEDROCK_BODY_DEPENDENCIES` maps module names to prebuilt directories;
each selected module still passes the standard complete source, dependency,
toolchain, and artifact identity checks.
