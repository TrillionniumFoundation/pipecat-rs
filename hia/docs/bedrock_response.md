# Bounded Bedrock Converse response ownership

`services/bedrock_response` is executable native HIA for the nonstreaming
response portion of `BedrockClient::converse`. It owns a caller-provided response
buffer across header, body-chunk, EOF, extraction, and cleanup calls. It also
exports pure complete-body text extraction. The emitted library performs the
JSON validation, path lookup, decoded-key duplicate handling, text decoding,
limit checks, state transitions, and result publication itself.

This is an ordinary dependency-closure build, with no new compiler profile,
Core patching, host business-logic callback, Rust production dependency, or
compiler-limit change. Native HTTP/TLS and actual request/idle clock effects
remain **OPEN**. The collector begins with an already decoded HTTP response
header view and subsequent body-byte chunks. The real original oracle executes
the complete unchanged Rust client over a test-only loopback HTTP connection.

## Original behavior and admitted boundary

The source of the contract is the unchanged
`rust/crates/pipecat-aws-bedrock/src/client.rs`, especially `response` and
`BedrockClient::converse`, together with the original locked `serde_json` default
Value semantics. The response phase has the following order:

1. A zero method output limit fails before preparation, network work, or output
   capacity checks. The native response `init` and pure text exports preserve
   this first error within their input domains.
2. A non-success HTTP status fails before MIME or body inspection.
3. The parsed Content-Type must be convertible to a visible ASCII header string;
   its first semicolon-delimited component, after space/tab trimming, must equal
   the case-sensitive `application/json` token.
4. A known Content-Length exceeding the configured response limit fails before
   body collection. Each received body chunk is also checked against the
   remaining response limit before copying.
5. The entire body is collected before any JSON selection. A declared-length
   short EOF is a transport failure.
6. Complete `serde_json::Value` admission precedes `/output/message/content`
   lookup. Invalid UTF-8, malformed JSON, unsupported nesting depth, a non-finite
   parsed number, or an invalid unknown/shadowed value rejects the whole body.
7. The path must resolve to an array. All object lookups compare decoded keys and
   choose the last matching key, including escaped spellings of the same key.
8. Array elements without a string `text`, and empty strings, are skipped. The
   first nonempty string is selected. Whitespace and NUL are not empty. The
   selected string is not trimmed, concatenated with later strings, or skipped
   in favor of a later shorter string.
9. The decoded string's UTF-8 byte length must fit the method output limit. Only
   after this complete policy pass are result-output capacities considered.

The original `BedrockLimits::max_response_bytes` admitted configuration range
of `1..=256 MiB` remains represented in the state. The native caller must supply
an already valid client configuration and request. This module does not repeat
the request schema, Context, model, credentials, endpoint, or configuration
constructor policy. Its method output limit is a positive Linux `usize`, carried
as `u64`; it does not add an 8 MiB cap to that separate method argument.

The additional native profile is **at most 1 MiB of accumulated body bytes**,
and the borrowed ABI independently caps each foreign buffer at 1 MiB. A larger
configured response limit is preserved. Crossing the native body profile returns
`0x80001804`, which is separate from the original response-limit error. There is
no silent truncation, partial-JSON success, or claim of the original 64 MiB
default response capacity. A caller must inspect every status and clear/abandon
the collector on a profile refusal.

The implementation uses `protocol/json_access`, `json_value`, and `json_string`
directly. It does not build a Value forest, so a legal body is not rejected merely
because an unrelated large array would exceed the forest's row/pool profile.
The retained 21,836-, 21,845-, and 32,768-element unknown arrays all execute in
this module's admitted body domain.

## ABI

All functions return Core `u32` status: zero is success. Foreign exports use the
existing borrowed-wrapper `u64` return, with ABI admission status in the high
32 bits and the Core status in the low 32 bits. Every `readbuf`/`mutbuf` is passed
as pointer and byte extent. Extent, non-null, arithmetic-wrap, and mutable-alias
checks happen in the ordinary generated wrapper before entering the Core.

```text
pc_bedrock_response_text_size(source: readbuf, max_output: u64,
                             meta: mutbuf) -> u32
pc_bedrock_response_text_write(source: readbuf, max_output: u64,
                              output: mutbuf, meta: mutbuf) -> u32

pc_bedrock_response_init(state: mutbuf, body: mutbuf,
                        max_response: u64, max_output: u64) -> u32
pc_bedrock_response_headers(state: mutbuf, body: mutbuf,
                           status: u32, content_type: readbuf,
                           content_length_known: u32,
                           content_length: u64) -> u32
pc_bedrock_response_feed(state: mutbuf, body: mutbuf,
                        chunk: readbuf) -> u32
pc_bedrock_response_eof(state: mutbuf, body: mutbuf) -> u32
pc_bedrock_response_size(state: mutbuf, body: mutbuf,
                        meta: mutbuf) -> u32
pc_bedrock_response_finish(state: mutbuf, body: mutbuf,
                          output: mutbuf, meta: mutbuf) -> u32
pc_bedrock_response_fail(state: mutbuf, body: mutbuf,
                        failure_kind: u32) -> u32
pc_bedrock_response_clear(state: mutbuf, body: mutbuf) -> u32
```

The two pure text exports accept one complete response body after transport
collection. They do not apply HTTP status, MIME, declared-length, or response
collection limits. Both fully validate the body before checking `meta` or text
output capacity. They leave every output unchanged on failure.

`meta` is 16 bytes containing two little-endian `u64` values:

| Offset | Value |
| ---: | --- |
| 0 | `some`: 0 for `None`, 1 for a selected nonempty text |
| 8 | Decoded UTF-8 byte count, zero for `None` |

Successful write/finish copies exactly the reported bytes, without a trailing
NUL. A selected NUL remains part of those bytes. `None` writes no text bytes.
All output tails and metadata tails are preserved. Even for `None`, a 16-byte
metadata output is required.

### Persistent state and lifecycle

The caller allocates at least 128 state bytes and at least
`min(max_response, 1 MiB)` body bytes. `init` zeros the entire supplied body
extent and initializes exactly the first 128 state bytes. State tails are
preserved. The body extent is fixed for that initialized collector.

The record consists of sixteen little-endian `u64` fields:

| Offset | Field |
| ---: | --- |
| 0 | Magic `0x31535242` (`BRS1`) |
| 8 | Version 1 |
| 16 | Phase: 0 awaiting headers, 1 collecting, 2 sealed, 3 finished, 4 failed |
| 24 | Currently retained response-byte count |
| 32 | Supplied body-buffer extent |
| 40 | Original configured maximum response bytes |
| 48 | Positive method maximum output bytes |
| 56 | Latched terminal Core error, otherwise zero |
| 64 | Observed HTTP status, zero before headers |
| 72 | Finished `some` flag, otherwise zero |
| 80 | Finished text byte count, otherwise zero |
| 88 | Whether Content-Length is known: 0 or 1 |
| 96 | Declared Content-Length; zero when unknown |
| 104 | Count of nonempty accepted body chunks |
| 112, 120 | Reserved zero |

Every lifecycle call validates record extents, magic/version, phase-dependent
fields, capacities, limits, reserved bytes, and count relationships before
accessing retained body bytes. The caller must retain and exclusively maintain
the same state/body storage between calls. These records are not authenticated
handles; a foreign caller must not forge a state or edit accepted body bytes.
JSON validity is still checked from the actual retained bytes at extraction.

`headers` accepts a parsed HTTP status in `100..=999` and the first selected
Content-Type header value's raw bytes. An absent header is an empty view.
The known-length flag is 0 or 1, and an unknown length must be zero. HTTP header
framing, duplicate-header policy, illegal wire headers, and dechunking are
upstream responsibilities; this is not an HTTP wire parser.

`feed` copies each accepted chunk and retains no input pointer. Empty chunks do
not increment the chunk count. A body-byte sequence beyond an accepted known
Content-Length is a carrier-contract error, because a conforming HTTP decoder
would not deliver it as part of that body. Chunk lengths are bounded by the ABI.

`eof` seals a completely received body. If a known Content-Length has not been
met, it latches the original transport error and erases the body. Unknown-length
and chunked bodies are sealed when the external transport reports body EOF.
No body JSON is parsed while collecting.

`size` requires a sealed body. It performs the same complete JSON/text policy
pass as `finish`, publishes only successful metadata, and never changes the
state/body, including on semantic failure. Its mutable views enforce exclusive
access during this operation; they do not imply a successful mutation.

`finish` requires a sealed body. It snapshots the response into a private erased
owner, validates/selects/decodes using native HIA, and publishes the result only
after all fallible work. On success it clears the entire supplied body extent,
sets phase 3, resets retained/chunk counts, and records `some`/text length. A JSON,
missing-content, or output-limit semantic failure clears the body and latches
phase 4 without changing caller result outputs. Capacity or allocation failure
preserves the complete state/body for retry and leaves result outputs unchanged.

`fail` is an explicit carrier event: kind 0 is transport failure, kind 1 is
timeout. It is accepted while awaiting headers or collecting, clears the body,
and latches the corresponding status. It does not perform I/O, read a clock, or
schedule any timeout. Header/feed/EOF/size/finish calls on an already failed
collector return the latched error. A finished collector does not emit again.

`clear` erases the whole body and exactly the first 128 state bytes. It can clean
up a damaged state as long as the state extent is sufficient. Reinitialization
is an explicit reset. No returned result depends on a retained source pointer.

## Error domain

Infrastructure and extra-profile codes are distinct from original semantic
errors. For result outputs, all nonzero statuses are transactional. Persistent
state intentionally changes on documented terminal semantic failure, as above.

| Core code | Meaning | Persistent owner effect |
| --- | --- | --- |
| `0x80001801` | Invalid state, lifecycle, or carrier contract/configuration-domain input | Unchanged |
| `0x80001802` | Insufficient state/body/output/metadata capacity | Unchanged |
| `0x80001803` | Private allocation failure | Unchanged; all acquired private owners erased |
| `0x80001804` | Accumulated body would exceed the explicit 1 MiB profile | Unchanged; rejected chunk is not accepted |
| `0x80001805` | Internal dependency contract inconsistency | Unchanged |
| `0x80001810` | `inference output limit must be positive` | `init` leaves caller buffers unchanged |
| `0x80001811` | `unexpected Bedrock content type` | Terminal erase |
| `0x80001812` | `Bedrock response exceeds configured limit` | Terminal erase |
| `0x80001813` | `invalid Bedrock Converse JSON` | `finish` erases; `size` leaves owner unchanged |
| `0x80001814` | `missing Bedrock Converse content` | `finish` erases; `size` leaves owner unchanged |
| `0x80001815` | `Bedrock inference output exceeds configured limit` | `finish` erases; `size` leaves owner unchanged |
| `0x80001816` | Transport event / declared-length short EOF | Terminal erase |
| `0x80001817` | Externally reported timeout | Terminal erase |
| `0x80001818` | Non-success HTTP status; numeric status remains in state offset 64 | Terminal erase |

The original `ServiceError` variants format these message payloads with their
`invalid request`, `invalid stream`, `transport error`, or `HTTP status` prefix.
The native ABI publishes status codes and the observed HTTP number; the test
compares their unambiguous mapping to actual original `ServiceError::to_string`.

## Original evidence

The four frozen original-evidence files are:

- `hia/tests/bedrock_response_oracle.rs`
- `hia/tests/bedrock_response_build_oracle.py`
- `hia/tests/bedrock_response_cases.py`
- `.github/workflows/bedrock_response_oracle.yml`

They were pushed at commit
`95e7c3567b47e847be891285e1586ad9a0bbaec6`. The Rust bridge calls the unchanged
public `BedrockClient::converse` through the complete original core, services,
AWS common, and Bedrock crates. It starts a test-only responder on literal
`127.0.0.1`, uses fixed virtual AWS credentials, observes the actual signed route
and request body, and sends configured length/chunked/EOF/truncated responses.
It does not copy the private response-selection algorithm or alter original
crate visibility. TCP write fragment sizes are test stimuli, not claims about
the HTTP client's received chunk boundaries.

The builder uses Rust 1.99.1, the original workspace lock and dependency
checksums, and an actual `--release --locked --offline` build after dependency
resolution. Its receipt binds 115 original source paths, bridge/builder/corpus,
resolved dependencies/features, the compiled library, and observation digest.
`load` checks the source/receipt and compiled-library digest;
`validate_fixture` checks source, corpus, observations, and execution digest.
The native fixture
test includes source, support, input, observation, and execution-digest mutation
controls; editing expected results does not silently create new evidence.

Two independent original executions completed with the same 1,110 ordered
observations:

| Original execution | Result |
| --- | --- |
| GitHub Actions run `49481010735`, job `152324223161` | All build/execution/source-binding/upload steps succeeded |
| Actions artifact `16853398645` | 1,977,028 bytes; ZIP SHA-256 `519acbbb392a4b2679fc4ec424b19c7dd37970ff1c1d6afbdb5316ff04a33cbd` |
| Independent `ai395` durable job `1a278a0b4e8-10ced-1ca80` | Succeeded, exit 0; complete durable output |
| Independent archive | 2,031,293 bytes; SHA-256 `fea70525e7841fff5ae2d30052e14abb93ca2bb9b5c7bd37f680f23a1cb61117` |

Each original execution made 2,220 actual `converse` calls and 2,132 loopback
HTTP requests: 349 selected text values, 157 `None` results, 604 original errors,
and zero bridge-input errors. The ordered observation digest on both hosts is
`6301c165de8be80b3bb432a51f717b9800b370930279e83562ef2175b8867cff`.
The checked-in fixture is the Actions artifact, SHA-256
`1dd7d7d8decd56146fcfd3f58bee01ebd49af6ce54f422977e13497ca6730960`;
its 1,110 observation records were also compared directly with the independent
host's validated fixture and were identical.
The independent archive was read in 31 version-bound pages, its complete digest
verified, 119 source paths checked against frozen Git bytes, and 13 artifact
hashes checked before loading the original library locally.

### Explicit exclusions and remaining work

The native collector pairs **1,105** corpus cases. Five other original
observations remain in the retained evidence and are explicitly excluded from
that count:

- Two valid original bodies contain 1,048,577 bytes. Their original result is
  `Some("ok")`; the native collector returns its separate `0x80001804` profile
  refusal after accepting only the preceding in-profile chunks, then the test
  clears the owner. They are not counted as semantic agreement.
- Three wire responses declare Content-Length `u64::MAX`. The original HTTP
  decoder rejects that sentinel before an accepted response/header view reaches
  the collector. They return the original transport error. Native HTTP decoding
  is OPEN; the tests do not synthesize an accepted header descriptor or claim
  these are native end-to-end passes.

The three real short-body EOF cases do enter the admitted collector domain and
match its terminal transport error. Injected transport/timeout events qualify
only state/error/cleanup behavior. Native sockets, TLS, HTTP wire decoding,
Content-Length syntax, real idle/request timeout effects, and full original
large-response capacity remain separate unresolved integration work.

## Native qualification

The ordinary pinned build succeeded with the complete dependency closure:

| Quantity | Actual |
| --- | ---: |
| Functions | 68 |
| Operations | 2,967 |
| Combined assembly lines | 4,672 |
| Combined assembly bytes | 199,938 |
| Whole-Core JSON value nodes | 55,441 |
| Canonical whole-Core bytes | 510,903 |
| Public borrowed exports | 10 |

The final Core identity is
`d8bcfdcdae69dbe16062e4e7ceda626d4b5188b6194a1d2268b02dbc0b639783`.
The qualified native shared artifact identity is
`83fd867ae77bb62ecc8bffe9d6e96a525eaed0c1e0e0be90710420cc0d0a9c57`.
The emitted library reports direct machine code and no fallback, C/Rust/LLVM
code generation, assembler, or production host callback. Successful build is
separate from the execution results below.

`test_bedrock_response_native.py` has eight test groups. Fresh original mode
passed in 9.897 seconds and retained mode passed in 9.474 seconds on the same
native artifact. A final fresh run using the independent Actions library and
the checked-in Actions fixture passed all eight groups in 8.818 seconds. Both
execution modes include:

- 1,105 complete collector/original pairs, with all five excluded observations
  classified explicitly as above;
- 986 pure complete-body text comparisons against applicable original results;
- 26,804 counted main-suite native calls, plus separate protected-page and
  allocation-observer subprocesses;
- capacity/error-priority checks, output and metadata tails, source canaries,
  mutable-owner retry, zero output limit, invalid state fields, lifecycle
  rejection, terminal cleanup, and explicit transport/timeout carrier events;
- every exported foreign-buffer extent/null/wrap/alias preflight, offsets 1–7,
  and overwriting header/chunk inputs after their borrow ends;
- protected pages at logical buffer ends, read-only source pages, zero-byte
  views at protected pages, and revoked prior header/chunk mappings before EOF
  and extraction;
- 240 allocator-observed paths and all 672 requested allocation failures,
  peak four simultaneous private owners, zero live owners after every call,
  and zero frees of nonzero private memory.

Fresh mode additionally replayed all 1,110 original corpus inputs through the
validated original shared library, making another 2,220 actual `converse`
calls. Retained mode performs no Rust execution and consumes only validated
source-bound original observations. The original library is test evidence and
is not linked or called by production HIA.

Reproduce using the existing pinned build and test tools:

```sh
python3 hia/services/generate_bedrock_response.py --check
python3 hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
  --module services/bedrock_response --output /tmp/bedrock-response-native
PIPECAT_HIA_BUILD_DIR=/tmp/bedrock-response-native \
  python3 hia/tests/test_bedrock_response_native.py -v
```

For a fresh comparison, additionally set `PIPECAT_BEDROCK_RESPONSE_ORACLE` to
the source-bound original library. `PIPECAT_BEDROCK_RESPONSE_FIXTURE` can select
an independently validated original fixture; otherwise the checked-in
`hia/tests/data/bedrock_response_original.json.gz` is used. A missing or changed
fixture/library/source binding fails explicitly.

## Independent integration replay

Root independently reran all eight tests with the CI-built complete original
Rust client: **8 passed in 16.725 seconds** (16.857 seconds including test-process
startup). All 1,110 original inputs executed through 2,220 actual Converse calls.
The suite repeated 1,105 collector and 986 pure-selection comparisons and all
672 allocation failures. Root verified all 119 CI source references (118 actual
build inputs plus the workflow), all 13 artifact bindings and exact equality
of all 1,110 observations across both original hosts. Complete receipts, logs
and explicit exclusions are retained in
[bedrock_response_native.json.gz](evidence/bedrock_response_native.json.gz).
