# Native collected-body Bedrock Converse response selection

`services/bedrock_converse.hia` implements the complete already-collected JSON
response selection performed by the original
`pipecat-aws-bedrock::client::BedrockClient::converse` method. It admits the
whole JSON Value, follows `/output/message/content`, scans that array and
returns the first nonempty text string, with the original byte limit and errors.

This is the non-streaming response boundary. The separate
`services/bedrock_stream` module implements ConverseDecoder events/finish.
The original non-streaming path does not combine text parts, execute tools,
emit usage, or construct reasoning blocks; this module preserves that behavior.

## Scope and calling preconditions

The caller has already collected the complete response body and enforced the
original configured total response byte limit. The request has already passed
the original prepare/configuration checks, and the response belongs to the
non-streaming Converse route. This module performs no HTTP/TLS, body chunk
collection, timeout, cancellation, credentials, response-status admission or
provider request conversion.

The original method checks `max_output_bytes > 0` before preparation and
transport. Both native exports retain that same positive-limit check before
JSON semantics. The supplied limit is an unsigned 64-bit byte count; it is not
a character count and is not silently clamped.

The original configurable max_response_bytes/default 64 MiB response collection
is not reimplemented by an input buffer length check here. Each foreign borrowed
extent has the separate **1 MiB** profile bound. Qualification covers complete
JSON bodies and outputs fitting that profile. Larger original responses require
another qualified storage/streaming interface.

## Preserved selection and error ordering

1. A zero max_output limit returns the original InvalidRequest condition.
2. The whole body must be an admitted `serde_json::Value`. Malformed UTF-8,
   invalid JSON, unpaired surrogate escapes, excessive depth and out-of-range
   numbers are rejected even in ignored fields, overwritten duplicate values,
   or later parts after a usable text string.
3. `/output/message/content` must resolve to an array. Missing fields or
   incompatible kinds anywhere along that path produce the original missing
   content protocol error.
4. Array elements without an object String `text` field are skipped.
   Empty text strings are also skipped. The first nonempty text is selected;
   later text parts are not concatenated or substituted when that first string
   exceeds the configured limit.
5. Its decoded UTF-8 byte length must fit max_output. Only then does the native
   writer check caller output capacity and copy the decoded bytes.
6. If the array contains no nonempty text, return no text and write nothing.

All object access follows last decoded key wins, including equivalent escaped
key spellings. The qualified JSON Value admission comes before selection; this
component does not rely on lexical JSON validity as a substitute for Value
semantics.

## Logical exports

| Export | Logical arguments | Core success |
|---|---|---|
| `pc_bedrock_converse_text_size` | source readbuf, max_output u64 | Selected UTF-8 byte length; 0 means original None |
| `pc_bedrock_converse_text` | source readbuf, max_output u64, output mutbuf | Same length; writes exactly that many bytes |

A logical borrowed buffer expands to `(pointer, uint64_length)`. Both
exports return a uint64 with foreign status in high32 and the Core result in
low32. Check high32 first:

| High32 | Meaning |
|---:|---|
| 0 | HIA function ran |
| 1 | An extent exceeds 1 MiB |
| 2 | Null pointer for a nonempty range |
| 3 | Pointer plus length wraps |
| 4 | A mutable range overlaps another nonempty range |

These ABI checks precede Core semantics, including the positive-limit guard.
The caller supplies live correctly sized allocations, keeps input immutable
during the synchronous call and grants exclusive access to mutable output.
Numeric pointer checks do not prove allocation provenance.

Core errors are:

| Low32 | Original/native meaning |
|---|---|
| `0x80000501` | InvalidRequest: inference output limit must be positive |
| `0x80000502` | Protocol: invalid Bedrock Converse JSON |
| `0x80000503` | Protocol: missing Bedrock Converse content |
| `0x80000504` | Protocol: Bedrock inference output exceeds configured limit |
| `0x80000505` | Native caller output capacity insufficient |
| `0x80000506` | Native temporary allocation failed |

A zero success result unambiguously represents original None because empty
strings are skipped. The output can contain NUL bytes; use the returned length.
The size export performs full admission, selection and original output-limit
checks. It does not inspect an output buffer or mutate the input.

Every failure preserves caller bytes. Successful writes preserve the unused
output tail. A no-text success writes nothing even when an output buffer was
supplied. Capacity and allocation errors are retryable because there is no
persistent decoder state or input consumption.

## Native composition, memory and bounds

The module directly depends on `protocol/json_access` and
`protocol/json_string`, whose closure adds `protocol/json_value`,
`protocol/json` and `protocol/utf8`. The pinned Value semantics include
the original serde_json 1.0.151 numeric admission, Unicode handling and depth
bound.

There are four new HIA functions. The complete closure contains 52 functions,
well below the pinned 128-function limit; neither function nor line limits were
raised. Array traversal advances over admitted value ranges in one pass instead
of repeatedly indexing from array position zero. Pointer traversal and text
lookups use native qualified accessors. No Python or Rust parser executes in
the production path.

Temporary native storage consists of a 32-byte metadata owner and a short
literal-key owner for each lookup. Each key is released before the next one.
Selection does not allocate a copy of the response or selected string; after
capacity admission the native string decoder writes directly to caller output.
All temporary owners are cleared before free on success and failure. This is
not a claim of stack/register erasure or constant-time execution.

## Original-source evidence

There is no public pure-body parser in the original crate: the selection code
is inside the async method after response collection. To keep the oracle free
of transport or service calls, the builder:

- compiles the complete unchanged original Bedrock and services crates;
- extracts the exact positive-limit guard and collected-body selection spans
  from `client.rs`, without changing those statements;
- extracts its exact `invalid` and `protocol` error helpers;
- wraps only those verbatim spans in a test-only function accepting the already
  collected `Vec<u8>` and configured output limit;
- binds each span by byte offsets and SHA256, along with the complete original
  crate sources, workspace/lock, bridge, emitted probe and artifact.

The oracle therefore executes the original collected-body logic. It does
**not** execute the async HTTP method, request preparation, collection limits,
timeouts or network lifecycle. Those remain explicit upstream responsibilities.

The retained deterministic gzip fixture contains **420 cases** and exact
original input/output transcripts. It includes first-text choice, skipped types,
empty/no-text arrays, duplicate and escaped keys, errors in ignored fields,
numeric overflow/underflow, Unicode/surrogates, malformed UTF-8, depth boundaries,
a 4096-element non-text prefix, seeded mixed arrays and an exact 1 MiB body.
Both native exports are compared against each original observation.

The seven native tests additionally qualify exact output capacity, error
precedence, failure atomicity, source/output canaries, foreign range guards,
native build claims and deterministic regeneration. The test-only allocator
interposer sweeps every allocation on 12 size/write success or rejecting paths,
checking zero leaked owners, zero dirty frees and unchanged caller bytes on
allocation failure.

The complete original crate is built using Rust 1.99.1 and the original lock.
Resolved name/version/source/checksum tuples must all match that lock. Cached
Cargo target files may be copied into a fresh oracle directory, but the prior
oracle is never modified.

## Reproduction

Build with the pinned Hepta checkout:

```sh
python3 -B hia/tools/build.py \
  --hepta /absolute/path/to/Hepta-pinned \
  --module services/bedrock_converse \
  --output /absolute/path/to/converse-build

PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
PIPECAT_HIA_BUILD_DIR=/absolute/path/to/converse-build \
TMPDIR=/absolute/path/to/tmp \
python3 -B -m unittest discover -s hia/tests -p test_bedrock_converse_native.py -v
```

Rebuild the test-only original-source oracle with cached dependencies:

```sh
TMPDIR=/absolute/path/to/tmp \
python3 -B hia/tests/build_bedrock_converse_oracle.py \
  --output /absolute/path/to/new-converse-original \
  --cargo /absolute/path/to/cargo \
  --rustc /absolute/path/to/rustc
```

The fixture remains losslessly compressed with gzip mtime zero and an empty
filename. No sample or exact transcript is discarded to reduce repository size.
