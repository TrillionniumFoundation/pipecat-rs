# Native RTVI client command admission

`protocol/rtvi_client.hia` implements the wire admission performed by the unchanged original `Envelope::parse_with_limit(...).client_command()` for **all twelve ClientCommand variants**. It returns validated borrowed payload spans, command identity, and audio/file/DTMF size information within the current 1 MiB foreign-buffer profile.

The module composes the native Envelope parser, JSON string/Value/access routines, Base64 codec, and RTVI PCM receive validation. The verified machine-code library imports only `abort`. It has no runtime Rust parser, Python callback, host JSON parser, heap allocation, or network operation.

The source of truth is the [original RTVI module](../../rust/crates/pipecat-protocol/src/rtvi.rs) and [original Cargo.lock](../../rust/Cargo.lock), with Serde 1.0.229 and serde_json 1.0.151. The test oracle calls the actual unchanged methods.

## API and caller storage

```text
pc_rtvi_client_parse(
    source: readbuf, work: mutbuf,
    envelope_scratch: mutbuf, output: mutbuf
) -> u32

pc_rtvi_client_parse_with_limit(
    source: readbuf, limit: usize, work: mutbuf,
    envelope_scratch: mutbuf, output: mutbuf
) -> u32
```

The default entry uses the original 1,048,576-byte wire limit. The explicit limit is compared with source length before parsing.

Success returns `0` and publishes exactly **320 bytes**. Allocate at least 128 bytes for Envelope scratch, `max(source_length,32)` bytes for work, and 320 bytes for output. The work guarantee covers ignored nesting, integer metadata, and JSON-unescaped Base64 strings. Smaller work buffers may suffice, but typed processing requires at least 32 bytes.

Envelope scratch receives the admitted Envelope record. Work is reused for stack frames, exact integer access, and decoded string bytes. Core v8 permits a mutable borrowed byte view at a read-only call parameter; decoded string contents therefore pass directly to the existing native Base64/PCM helpers.

Scratch buffers may change before a later failure. **Output is atomic**: all parsing, schema, semantic, size, scratch-capacity and output-capacity checks finish before any output byte changes. Successful calls preserve output bytes after 320. Envelope scratch bytes after 128 and source bytes remain untouched.

Every allocation must remain live throughout the synchronous call. Source and the three mutable buffers must be mutually disjoint. Foreign guard failures occur before the HIA body and leave all mutable buffers unchanged.

Each buffer becomes pointer/length in C:

```c
uint64_t pc_rtvi_client_parse(
    const uint8_t *source, uint64_t source_length,
    uint8_t *work, uint64_t work_length,
    uint8_t *envelope_scratch, uint64_t envelope_scratch_length,
    uint8_t *output, uint64_t output_length);

uint64_t pc_rtvi_client_parse_with_limit(
    const uint8_t *source, uint64_t source_length, uint64_t limit,
    uint8_t *work, uint64_t work_length,
    uint8_t *envelope_scratch, uint64_t envelope_scratch_length,
    uint8_t *output, uint64_t output_length);
```

Inspect the upper 32-bit ABI status before the lower 32-bit HIA result.

## Command identities and payload fields

| ID | Wire type | Ordered fields in metadata |
| --- | --- | --- |
| 1 | `client-ready` | `version`, `about` |
| 2 | `disconnect-bot` | None |
| 3 | `client-message` | `t`, `d` |
| 4 | `send-text` | `content`, `options` |
| 5 | `send-file` | `content`, `file`, `options` |
| 6 | `raw-audio` | `base64Audio`, `sampleRate`, `numChannels` |
| 7 | `raw-audio-batch` | `base64AudioBatch`, `sampleRate`, `numChannels` |
| 8 | `dtmf` | `buttons` |
| 9 | `llm-function-call-result` | `function_name`, `tool_call_id`, `arguments`, `result` |
| 10 | `ui-event` | `event`, `payload` |
| 11 | `ui-snapshot` | `tree` |
| 12 | `ui-cancel-job-group` | `job_id`, `reason` |

Every variant requires a non-null id; an empty string is valid. This check follows Envelope admission and precedes command dispatch.

### Client-ready, disconnect, and ordinary payload structs

Client-ready preserves the original special path. Only object-valued data is inspected. Version is retained only when it is a string. About is retained only when it successfully deserializes as AboutClient; invalid about becomes absent instead of rejecting the command. AboutClient requires library and permits optional library_version, platform, platform_version, and arbitrary platform_details. It accepts an ordinary object or positional struct array. Array/scalar/null client-ready data itself is ignored because the original first calls data.as_object().

Disconnect-bot requires absent/null data. Empty objects and arrays are rejected.

Client-message requires string t with optional arbitrary Value d. Send-text requires string content and optional SendTextOptions. The options fields run_immediately and audio_response are booleans defaulting to true when missing; explicit null fails. Present `[]` or `{}` options therefore produce both defaults, while omitted/null options mean no options.

Function-call-result requires string function_name and tool_call_id, an object-valued arguments map, and a present arbitrary result Value. An explicit null result is valid; missing result fails.

UI-event requires string event and optional arbitrary payload. UI-cancel-job-group requires string job_id and optional string reason.

### Files

Send-file validates all original fields before File::validate:

- Content is a required string.
- File requires format and source, with optional string name.
- Optional SendFileOptions has two default-true booleans and an optional object-valued custom_options map.
- Bytes sources require string bytes and optional u32 width/height.
- URL sources require string url.

Format must be nonempty. Bytes must decode as canonical standard Base64, including padding and discarded-bit checks. URL must be nonempty. Empty names, empty valid byte content, zero dimensions, and whitespace-only nonempty format/URL strings retain their original behavior.

Actual Serde FileSource representations include:

```json
{"type":"bytes","bytes":"AAA=","width":1,"height":2}
["bytes","AAA=",1,2]
{"type":0,"bytes":"AAA="}
[0,"AAA="]
{"type":"url","url":"x"}
["url","x"]
{"type":1,"url":"x"}
[1,"x"]
```

Stored unsigned ordinal `0` selects bytes and `1` selects URL. Other ordinals, floats such as `0.0`, negative zero, booleans and null fail. Byte sequences allow trailing optional dimensions; URL sequences have exactly two elements including the tag.

### PCM audio and batches

The original camelCase fields and stored u32/u16 primitive domains are enforced. Rate and channels must be positive for valid PCM. Each Base64 string is JSON-unescaped into work, then validated through the existing Base64/RTVI receive helpers. Decoded length must be divisible by `2*channels`. Empty records are valid. An empty batch still requires valid positive format.

Single-record validation decodes Base64 before checking PCM format. Batch validation checks its empty PCM format before visiting strings. This preserves original Base64 versus invalid-format error precedence.

The output reports total decoded bytes and record count. PCM bytes are not copied into this metadata record. Existing unquote and receive APIs consume the retained spans when the caller needs decoded storage.

### DTMF

Buttons must be a nonempty vector of the twelve original digits. The actual command path accepts strings and external unit-enum maps:

```json
["0","*",{"#":null},{"9":{}}]
```

The empty-object payload is intentional: ClientCommand's adjacent tagging buffers content through Serde's ContentDeserializer, whose unit deserializer accepts an empty map as well as unit/null. Empty arrays, nonempty object payloads, numeric payloads, and maps with more than one distinct digit key fail.

Value duplicates collapse first. `{"0":1,"0":null}` is accepted; `{"0":null,"0":1}` fails. Escaped-equivalent keys collapse identically. This is the measured client_command path, not a claim about every direct DtmfDigit deserializer.

### Recursive accessibility trees

UI-snapshot validates all original fields and every descendant:

- A11ySnapshot requires root and stored u64 captured_at, with optional selection.
- A11yNode requires string ref/role, optional string name/value, string-vector state, u32 level/colcount/rowcount, and recursively typed children.
- A11ySelection requires string ref/text and optional stored u64 start_offset/end_offset.
- All three retain unknown fields through flattened Value maps.

These three flattened structs require objects. UiSnapshotData itself remains an ordinary struct and accepts a positional array containing its tree. Native recursion operates on strictly smaller admitted source spans; the Envelope data recursion limit bounds depth first. Qualification covers the tested representation's exact boundary of 62 accepted chained nodes versus 63 rejected nodes.

## Exact Serde-from-Value semantics

Envelope parsing first admits data as default JSON Value. Every raw payload value must therefore satisfy strict Unicode, actual numeric-range, and recursion checks, including values later ignored by a typed schema. Permissive IgnoredAny handling remains confined to unknown outer Envelope fields through the Envelope dependency.

Within valid data, decoded duplicate keys collapse to the **last occurrence**. The native locator returns that occurrence. Earlier valid-JSON values with wrong schema types can be replaced by later correctly typed values; earlier malformed Unicode or nonfinite numeric values still fail initial Value admission.

Ordinary payload structs accept positional arrays, enforce required elements, apply trailing defaults, and reject excess elements. Flattened structs retain object-only admission.

Unsigned integer fields use exact stored-Value classification. Negative zero, decimal/exponent syntax, and finite values stored as floating point fail integer extraction even when mathematically integral. u16/u32 bounds are checked after exact u64 access. No general floating-point conversion is added.

## Output layout

The result is forty little-endian u64 words. Bytes `0..127` are the unchanged [Envelope record](rtvi_envelope.md#metadata), including original type/id/data spans.

| Offset | Meaning |
| --- | --- |
| 128 | Command ID, 1–12. |
| 136 | Active top-level payload field count, 0–4. |
| 144 | Decoded file bytes for byte-file sources, total PCM bytes for audio, digit count for DTMF, otherwise zero. |
| 152 | Audio record count: one for raw-audio, batch length for raw-audio-batch, otherwise zero. |
| 160, 200, 240, 280 | Four 40-byte field records. |

Each active field record contains:

| Relative offset | Meaning |
| --- | --- |
| 0 | Field ordinal beginning at 1 in the command table. |
| 8 | Kind: 0 absent option, 1 object, 2 array, 3 string, 4 number, 5 true, 6 false, 7 explicit required null. |
| 16 | Original source token start; zero for absent options. |
| 24 | Original token length; zero for absent options. |
| 32 | Decoded byte length for strings; immediate element count for arrays; exact integer bits for sampleRate/numChannels; otherwise zero. |

Unused records are five zero words. Absent options retain their active ordinal and kind zero. Explicit null Option values also become kind zero; a required arbitrary null result retains kind seven and its span. Client-ready's filtered fields are represented accordingly.

Nested typed options/file/tree values retain validated source spans, including positional representations and unknown fields. Their defaults and canonical serialization are not materialized into an owned tree. Offsets remain valid while the source is live and unchanged; existing string and JSON access range APIs use them without host slicing.

## Results and boundaries

| Low result | Meaning |
| --- | --- |
| `0` | Complete success; 320 bytes published. |
| `0x80000001` | Original JSON/deserialization category: syntax, Unicode, range/depth admission, missing required field, wrong type, unknown variant, or invalid positional shape. |
| `0x80000002` | Output shorter than 320 after successful validation. |
| `0x80000003` | Insufficient work or Envelope scratch. |
| `0x80000004` | Invalid RTVI label. |
| `0x80000005` | Empty RTVI type. |
| `0x80000006` | Source exceeds requested wire limit. |
| `0x80000007` | Missing RTVI id option. |
| `0x80000008` | Original semantic InvalidField category: empty buttons, empty file format/URL, or invalid PCM format. |
| `0x80000009` | Original Base64 decode error category. |

These categories do not reproduce error text, line/column, or the individual InvalidField label. Additional caller scratch limits can cause a resource refusal before a later semantic error.

Each foreign extent is capped at 1 MiB. Upper-word guard statuses are `1` oversized extent, `2` null nonempty range, `3` pointer overflow, and `4` mutable overlap. The low word is zero on a guard refusal. Larger custom wire limits do not enlarge this ABI ceiling.

## Independent qualification

The test-only bridge invokes unchanged Envelope parsing followed by client_command and serializes the actual original command. The builder preserves rtvi.rs, checks every resolved dependency identity/checksum against the original lock, and records original source/bridge/lock/library hashes and compiler versions.

The mandatory corpus contains **3,577 actual original outcomes**, including canonical successes. It covers all twelve variants, every schema field including nested optional fields, positional/default rules, duplicate collapse, numeric enum tags, DTMF content-buffer behavior, escaped Base64 and PCM batches, recursive flattened snapshots, integer boundaries, wire errors, and deterministic mutations. Default CI verifies provenance and corpus hash and executes every case. Missing or mismatched evidence fails.

Final qualified runs both passed **7 tests, zero skips**:

| Run | Native calls | Live original calls | Reconstructed command comparisons |
| --- | ---: | ---: | ---: |
| Default, no Rust required | 4,019 | Mandatory recorded controls | — |
| Live | 7,019 | 8,280 | 1,670 included in original count |

For each live success, tests reconstruct payload objects from native field spans, invoke the original parser again, and require equal canonical typed commands. This verifies that last duplicates, positional fields, filtered client-ready options, and selected spans preserve command semantics.

The live run adds 3,000 input mutations, qualifies 1,548 audio records and 438 recursively typed nodes, and checks every insufficient output capacity 0–319, scratch limits, semantic precedence, exact 1 MiB input, unaligned storage, all mutable-overlap pairs, and 36 foreign guard refusals. Source bytes, output atomicity, canaries, and unused tails are checked. Prebuilt runs took 4.616 seconds live and 3.247 seconds default; these are qualification observations.

### Reproduce

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
python3 -B hia/tools/build.py --module protocol/rtvi_client \
  --output /tmp/pipecat-client-native

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-client-native \
python3 -B hia/tests/test_rtvi_client_native.py \
  --report /tmp/pipecat-client-default-report.json

python3 -B hia/tests/build_rtvi_client_oracle.py \
  --output /tmp/pipecat-client-original \
  --cargo /path/to/cargo --rustc /path/to/rustc

PIPECAT_HIA_BUILD_DIR=/tmp/pipecat-client-native \
PIPECAT_RTVI_CLIENT_ORACLE=/tmp/pipecat-client-original/target/release/libpipecat_rtvi_client_original_oracle.so \
python3 -B hia/tests/test_rtvi_client_native.py \
  --report /tmp/pipecat-client-live-report.json
```

The reference build used rustc/cargo 1.98.0; Cargo needs locked crates cached or fetch access. Explicit oracle loading/provenance failures are hard failures. Extra live mutations supplement mandatory original controls, with no default skipped tests.

Golden regeneration is an explicit maintenance action:

```sh
python3 -B hia/tests/test_rtvi_client_native.py --write-golden \
  --oracle /tmp/pipecat-client-original/target/release/libpipecat_rtvi_client_original_oracle.so
```

## Remaining scope

All twelve client schemas and borrowed payload admission are implemented within these bounds. This module does not allocate owned ClientCommand trees, serialize all typed commands, materialize general floating-point Values, directly return PCM/file byte buffers, parse all server events, enlarge foreign message extents, or provide network/async ownership. Existing receive/string modules support separate decoded-byte operations; transport and effect ownership remain separate work.

