# Native Bedrock prepared-body request construction

Status: **native model-route and prepared-body request construction qualified**.
The services/bedrock_request component joins the frozen AWS endpoint and POST
signer components into one executable native entrypoint. It validates
credentials, region and the original numeric configuration limits, applies
Bedrock endpoint admission, constructs the model URL path and canonical URI,
formats the signing host, signs the supplied body, and adds the original
streaming or non-streaming Accept header.

This is a prepared-body construction component. It does not replace the
complete original BedrockClient::signed_request, the Bedrock provider,
or its transport and lifecycle.

## Required upstream inputs

Two source boundaries remain explicit:

1. **One parsed origin.** Raw endpoint text, parsed scheme, normalized host,
   normalized path, username/password/query/fragment flags, normalized port and
   serialized origin must all come from one parsing of the same raw endpoint.
   This module calls native endpoint admission but does not parse or
   independently establish that relationship.
2. **One prepared model/body.** The resolved model and serialized JSON body must
   be the output of an admitted Bedrock preparation operation. CompletionRequest
   serialization, context validation, settings resolution, provider schema
   conversion, media handling, tools, and JSON admissibility remain upstream.
   The body is a borrowed byte string. The native component checks its byte
   count and signs it; it does not parse or transform that JSON.

The native configuration stage implements the numeric limits and retry checks
from the original BedrockConfig::url. Timeout flags must describe the actual
configuration's zero/nonzero Duration values. It does not construct an HTTP
client or apply those durations to a connection.

The original default request limit is **24 MiB**, and its configuration allows
limits up to **64 MiB**. This module accepts those configuration values but each
foreign buffer, including the body, is independently capped at **1 MiB** by
the pinned native ABI. Supporting the original larger request sizes remains
an integration task.

The native entrypoint's output identifies POST, the final URL, sorted header
values, sensitivity flags and supplied body length. The body remains in the
caller's original allocation. No socket, owned HTTP request or session is created.

## Execution order and model routes

After foreign-ABI and descriptor checks, native execution proceeds through:

1. Credential validation, matching the original credential constructor.
2. Region validation.
3. Complete original numeric limits and retry-timeout validation.
4. Frozen Bedrock endpoint admission on supplied parsed components.
5. Prepared-body configured byte limit.
6. Resolved-model validation.
7. Serialized-origin representation and timestamp validation.
8. Model route, canonical URI and signing-host construction.
9. Frozen native POST signing with service bedrock.
10. Accept addition after signing, final size calculation and optional commit.

The first CompletionRequest bounded_json, context/settings checks,
adapter::prepare and provider-body JSON conversion from the original prepare
path are upstream. Their failure order is not reproduced by passing this ABI
an arbitrary model and byte string. Its supported contract is an admitted
prepared model/body; model and byte-limit rechecks protect that boundary.

Region precedes limits; limits precede endpoint admission. For supported model
identifiers, the generated path has no standalone dot segment that would be
changed by the original Url::set_path. Tests compare against that original
mutation and equality check. Recoverable native allocation failures are
additional ABI outcomes and can occur while creating validation copies.

The resolved-model rules are exactly those in BedrockSettings::resolve:
1..2048 bytes, ASCII alphanumeric or one of -._:/, and no slash-separated
segment equal to "." or "..". Empty segments are allowed: a//b is admitted.
Other dot-containing strings such as "..." and ".hidden" retain their original
admitted behavior.

| Value | Native construction |
|---|---|
| URL path | /model/{encode(model)}/{suffix} |
| Canonical URI | /model/{encode(encode(model))}/{suffix} |
| Streaming suffix | converse-stream |
| Non-streaming suffix | converse |

Both encodings call the frozen native AWS component codec. A model colon
becomes %3A in the URL path and %253A in the canonical URI. A slash inside the
model becomes %2F and %252F, respectively.

The standalone native route API enforces the resolved-model subset. It does
not claim equality to invoking the original private route() with arbitrary
strings that the original settings layer would reject.

The admitted origin has parsed path "/" and no disallowed user information,
query or fragment. Its serialization ends in "/"; final URL construction
replaces that last slash with the native model path. This relies on the
same-parse contract and does not establish it.

## Configuration fields: native checks and upstream obligations

| Field | This module checks | Still supplied or implemented upstream |
|---|---|---|
| Credentials | Original access/secret/token byte limits and classes | Persistent owned object, clone, equality and redacted Debug |
| Region | Original region grammar | Settings/configuration source |
| max_request_bytes | 1..64 MiB; prepared body must fit | First original CompletionRequest serialization/limit and JSON production; body ABI remains 1 MiB |
| max_event_bytes | 16 bytes..16 MiB | Event buffering and decoding lifecycle |
| max_response_bytes | 1..256 MiB | Actual response counting and consumption |
| max_output_bytes | 1..8 MiB | Actual provider-output accounting |
| queue_capacity | 1..1024 and queue_capacity * max_output_bytes <=256 MiB | Queue creation, ownership and backpressure |
| Connect timeout | Supplied nonzero bit must be set | Actual Duration, its truthful zero/nonzero representation and connection timer |
| Idle timeout | Supplied nonzero bit must be set | Actual Duration and stream idle timer |
| Request timeout | Supplied nonzero bit must be set | Actual Duration and whole-request timer |
| Retry kind | Never or OnceOnHeaderTimeout | Retry execution |
| Retry timeout | Nonzero when retry kind is OnceOnHeaderTimeout | Actual Duration and header-timeout timer |
| Endpoint | Original Bedrock policy on supplied parsed fields | Complete URL parser and same-parse provenance |
| Timestamp | Original calendar/format validation | Clock read and UTC formatting |
| Resolved model | Original identifier grammar and bounds | Sparse settings resolution and other settings admission |
| Prepared body | Byte limit and exact signing of supplied bytes | CompletionRequest/context/provider schema validation and JSON serialization |

The original queue-product check uses saturating multiplication. Native code
first validates both factors; their admitted bounds prove the subsequent
multiplication cannot overflow, and the same product limit is applied.

Endpoint admission uses provider 3 of aws_endpoint: the exact regional
https://bedrock-runtime.{region}.{domain}/ origin, or an allowed HTTP/HTTPS
literal-loopback origin. Route checks precede exact raw-string equality.
Numeric-host and default-port normalization and IPv6/IDNA parsing remain upstream.

## Public ABI

Every buffer is a native pointer and uint64_t byte length. Each foreign extent
is at most 1,048,576 bytes. Calls return uint64_t: high 32 bits are foreign-ABI
status, low 32 bits are the HIA result. Scalar arguments are uint32_t.

| Function | Arguments | Success |
|---|---|---|
| pc_bedrock_model_validate | model | 0 |
| pc_bedrock_route_size | model, streaming | Combined path/canonical bytes |
| pc_bedrock_route | model, streaming, output, report | Combined bytes written |
| pc_bedrock_request | fields, strings, body, output, report, measure | Required or written output bytes |

The request entrypoint uses five foreign ranges. Its descriptor avoids the
pinned eight-range bound; functions and control-flow blocks remain within
the 16-parameter bound.

streaming and measure are each exactly 0 or 1. measure=1 performs validation,
route construction and signing, then returns required bytes without changing
any caller buffer. Output/report can be empty null buffers. Measurement is
not advertised as cheap or hash-free. measure=0 performs the same work, checks
capacity, then commits exact output/report prefixes. Foreign alias and extent
checks apply in both modes.

Standalone route output contains path then canonical URI, without terminators.
Its 16-byte report is four little-endian uint32_t values: path offset (zero),
path length, canonical offset (path length), and canonical length.

### Request descriptor

fields is exactly **160 bytes**. The first 32 bytes are eight little-endian
uint32_t values:

| Offset | Value |
|---:|---|
| 0 | Session token present, 0 or 1 |
| 4 | Streaming, 0 or 1 |
| 8 | Parsed URL flags |
| 12 | Parsed port, 0..65535 |
| 16 | Parsed port present, 0 or 1 |
| 20 | Timeout nonzero flags |
| 24 | Retry kind: 0 Never, 1 OnceOnHeaderTimeout |
| 28 | Reserved zero |

Parsed URL flags use bit 0 for nonempty username, bit 1 for present password,
bit 2 for present query, bit 3 for present fragment and bit 4 for present host.
Other bits are invalid. Empty query/fragment still mean present. A missing
host requires an empty host field.

The port is the parser's normalized explicit port. When port_present is zero,
numeric port must be zero. A present port of zero remains allowed.

Timeout flags use bit 0 for nonzero connect, bit 1 for nonzero idle, bit 2 for
nonzero request and bit 3 for nonzero retry timeout. Other bits are invalid.
Bit 3 is irrelevant for Never, matching the original absence of that check.

Five little-endian uint64_t limits follow:

| Offset | Value |
|---:|---|
| 32 | max_request_bytes |
| 40 | max_event_bytes |
| 48 | max_response_bytes |
| 56 | max_output_bytes |
| 64 | queue_capacity |

Starting at byte 72, eleven little-endian uint32_t pairs contain
(offset, byte length) spans within strings:

| Pair | Descriptor offset | String |
|---|---:|---|
| 0 | 72 | Access key |
| 1 | 80 | Secret key |
| 2 | 88 | Session token; empty when absent |
| 3 | 96 | Region |
| 4 | 104 | Explicit timestamp |
| 5 | 112 | Resolved model |
| 6 | 120 | Raw endpoint |
| 7 | 128 | Parsed scheme |
| 8 | 136 | Parsed host |
| 9 | 144 | Parsed origin path |
| 10 | 152 | Serialized origin |

Every span must be within strings. Read-only spans may overlap, and unused
trailing bytes are permitted. Packing does not ask a host language to encode
the model, format a route, concatenate canonical text or compute a signature.

Credentials, region and timestamp use the frozen native validators, including
the original locked Chrono date and leap-second behavior.

## Request output and report

The output arena concatenates these strings without terminators:

1. Model URL path.
2. Canonical URI.
3. Final URL.
4. Formatted host.
5. Accept value.
6. Complete frozen SigV4 POST arena.
7. Final sorted header block including Accept.

Headers use lowercase name, colon, value and LF. This is an interchange format
for a future adapter; HTTP wire framing and owned request objects remain separate.

Accept is added **after** signing. Streaming uses
application/vnd.amazon.eventstream; non-streaming uses application/json.
Accept is absent from the SigV4 signed-header names and canonical headers.
Signing service is always bedrock. Authorization and a present session-token
header retain their sensitive flags; other headers are not marked sensitive.

The report requires **144 bytes**. Its first eight little-endian uint32_t values
are:

| Offset | Value |
|---:|---|
| 0 | Total output bytes |
| 4 | Method tag: 1 means POST |
| 8 | Final header count: 6 or 7 |
| 12 | Sensitivity flags: bit 0 authorization, bit 1 session token |
| 16 | Supplied borrowed body byte length |
| 20 | Streaming, 0 or 1 |
| 24 | Reserved zero |
| 28 | Reserved zero |

Fourteen (offset, length) pairs follow, relative to the output arena:

| Report offset | Span |
|---:|---|
| 32 | Model URL path |
| 40 | Canonical URI |
| 48 | Final URL |
| 56 | Formatted host |
| 64 | Accept value |
| 72 | Final sorted header block |
| 80 | Complete SigV4 POST arena |
| 88 | Canonical POST request |
| 96 | Credential scope |
| 104 | String to sign |
| 112 | Signature hexadecimal value |
| 120 | Authorization value |
| 128 | Signed-header names |
| 136 | Body SHA-256 hexadecimal value |

All spans are bounded by reported total bytes. The report does not own the body
or contain a native body pointer. The caller keeps the body alive while a
subsequent request adapter uses it.

Sensitivity flags are data for that adapter; they do not suppress logging or
implement redacted Debug. Treat the whole arena as authentication material.

## Errors and ownership

| HIA result | Meaning |
|---|---|
| 0x80000001 | Malformed descriptor, reserved bits or invalid scalar representation |
| 0x80000002 | Output/report capacity too small |
| 0x80000003 | Required native arena exceeds 1 MiB |
| 0x80000004 | Native temporary allocation failed |
| 0x80000010 | Invalid credentials |
| 0x80000011 | Invalid region |
| 0x80000012 | Invalid Bedrock limits or retry timeout |
| 0x80000013 | Endpoint policy rejected supplied parsed origin |
| 0x80000014 | Prepared body exceeds configured request limit |
| 0x80000015 | Invalid resolved model |
| 0x80000016 | Invalid timestamp or signing input |
| 0x80000017 | Serialized origin is empty, invalid UTF-8 or lacks final slash |

Every native error leaves **all caller buffers unchanged**. Write success
changes only the required output prefix and first 144 report bytes. Standalone
route success changes its output prefix and first 16 report bytes. Extra
capacity and all inputs are preserved.

Temporary validation copies, routes, host, packed signing fields, signing
output, report and SHA/HMAC scratch are native-owned. Failure paths release
owners acquired so far. Qualified paths clear owned bytes before release,
including copied secrets. No persistent credential object is introduced.

Allocation sites form a fixed sequence, not a request-controlled allocation
loop. Each field copy is bounded by the 1 MiB source extent. The largest initial
validation group has five field copies. Model, route, packed signing-string,
POST-output and final-output sizes are bounded before their associated
construction. The frozen signer enforces its own arena/scratch limits.

Foreign status 1 means an extent is over its manifest bound; 2 means null with
nonzero length; 3 means address arithmetic wraps; 4 means a mutable extent
overlaps another nonempty argument. Read-only buffers may alias. These guards
do not establish pointer liveness: callers must provide accessible allocations.

Observable temporary clearing and caller atomicity are qualified. Constant-time
behavior, stack/register erasure and broader side-channel resistance are not.

## Native composition

The component composes protocol/aws_endpoint and protocol/aws_sigv4. Their
shared AWS validation, UTF-8 and SHA-256/HMAC dependencies are included once.

The new module contributes **8 functions and 2,599 source lines**. Composition
uses all **128 functions** admitted by the pinned compiler and stays within
its 16,384-line limit. Neither compiler limits nor frozen dependencies were
modified. Additional functions cannot simply be appended to this monolithic
composition without reorganizing it or qualifying other compiler/linkage support.

Hepta commit dafd797f12c3175241d5977166a243db51b2cea7 emits the machine code
directly. The receipt records no fallback, C generation, Rust generation, LLVM
generation or external assembler. Runtime support is allocation/free, abort
and ordinary byte-memory operations.

generate_bedrock_request.py is deterministic authoring-time expansion. The
committed HIA is production source. Python, the Rust oracle and the allocator
test's C interposer do not construct production requests or sign them.

## Qualification

**15 native tests passed, with no skips.**

The oracle builds the complete unchanged pipecat-aws-bedrock crate and invokes
public BedrockClient::new, prepare and signed_request. URLs, bodies, all header
values and header sensitivity come from its actual reqwest::Request. No network
request is sent.

The complete original private route() method is additionally copied
byte-for-byte into a minimal test probe to expose its Url::set_path mutation
and equality check. Whole client source and exact method span are hash-bound.
Model acceptance comes from original BedrockSettings::resolve.


The complete retained fixture is data/bedrock_request_original.json.gz, using
lossless deterministic gzip with mtime=0 and an empty filename. All 722 cases
and oracle/source/transcript bindings are preserved. Its decompressed JSON
SHA-256 is 65800106ab13a1a7c441c6b78d30d70ee3d508e9b01aadfc60bff225c9741ca0.
Only the compressed representation is retained in the repository.

Original client SHA-256:
4e859b37567dd65b4776e131278023795fb6ca0cafc109c2f8060a6edea27701.

The receipt binds source/manifests for original core, services, AWS common and
Bedrock crates, workspace manifest, Cargo.lock, bridge, route probe, executable
and exact input/output transcripts. Original source hashes are rechecked after
building.

Oracle Rust **1.99.1** satisfies the workspace's declared Rust 1.99 requirement.
The build is cargo build --release --offline, without an
--ignore-rust-version override. Every resolved dependency's name, version,
source and checksum matches the original lockfile.

| Evidence from the 722-case fixture | Count |
|---|---:|
| Original public-client request cases | 404 |
| Requests eligible for this prepared-body / parsed-origin boundary | 387 |
| Successful full original requests matched | 195 |
| Eligible original request rejections matched | 192 |
| Original resolved-model acceptance comparisons | 318 |
| Admitted-model routes matched against complete original route() | 170 |

The **17 excluded request cases** are precisely 3 original URL parser failures
and 14 upstream model/adapter failures. They stay in the fixture and are
excluded from the 387 eligible request comparisons. Their input boundary is
not qualified by this request ABI. Model rules receive separate original
settings/route coverage. Evidence rows overlap and must not be summed into
an invented unique-case count.

Additional evidence covers:

- All configuration limit boundaries, overflow-sized integers, queue-product
  bounds and 32 timeout/retry combinations.
- Combined-invalid-input cases checking credential, region, limits, endpoint,
  body, model and signing error precedence at the documented boundaries.
- Ordinary model IDs, ARNs, colons, encoded slashes, repeated slash segments,
  maximum model length, both route suffixes and both Accept values.
- Regional and China origins, IPv4/IPv6 loopback, parser-normalized numeric
  hosts, ports, empty query/fragment and user information.
- Exactly 1 MiB of prepared body from the actual original adapter, signed
  successfully by the complete original client.
- Independent standard-library SHA-256/HMAC checks of every exposed signing
  value, anchored by the original client request/header comparison.
- Capacity rejection, full strings/body extents, read-only aliasing,
  malformed descriptors, native extent/null/wrap/alias guards, canaries,
  suffix preservation and measure-mode nonmutation.
- Exact 1 MiB output and one-byte-over rejection using deliberately inconsistent
  serialized-origin metadata. This is a defensive resource-bound test and is
  explicitly not URL parser or same-parse qualification.
- **80 injected allocation failures:** all 39 allocation attempts of the
  qualified request fixture in both measure and write mode, plus both
  standalone route allocations. Every failure preserves caller bytes and
  reports zero live owners and zero uncleared tracked frees. Semantic and
  capacity rejection paths are also observed by the interposer.

### Reproduction

Use fresh output directories and the pinned compiler:

```sh
python3 -B hia/services/generate_bedrock_request.py --check
python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
  --module services/bedrock_request --output /absolute/new-bedrock-build
PIPECAT_HIA_BUILD_DIR=/absolute/new-bedrock-build \
  python3 -B -m unittest discover -s hia/tests \
  -p 'test_bedrock_request_native.py' -v
python3 -B hia/tests/build_bedrock_request_oracle.py \
  --cargo /absolute/cargo --rustc /absolute/rustc \
  --output /absolute/new-bedrock-oracle
```

The oracle requires an original-compatible Rust toolchain and cached locked
dependencies. Allocator tests require Linux glibc and a C compiler for the
test-only interposer. Neither toolchain participates in native production
construction.

## Remaining Bedrock work

Still outside this component:

- Complete URL parsing, normalization, serialization and same-parse provenance.
- CompletionRequest size admission and context/settings resolution.
- Provider schema conversion, media, tools, inference settings, bounded JSON
  serialization and the original larger request-size range.
- Persistent credential ownership, independent clone, equality and redacted
  Debug wrappers.
- Native clock acquisition and UTC formatting; an explicit timestamp is required.
- HTTP client/request ownership, no-proxy and redirect policy, TLS, connection,
  execution, timers and retries.
- Response status/content-type/size checks, Converse response decoding,
  EventStream-to-provider-event integration, cancellation, backpressure and
  service/session lifecycle.

The completed native path is admitted parsed origin plus prepared body to
model route, canonical URI, final URL and signed request metadata. Its tests
do not close the remaining parser, provider-body or transport responsibilities.
