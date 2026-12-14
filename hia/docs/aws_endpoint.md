# Native AWS endpoint planning and admission

Status: **native endpoint planning, post-parse admission and signing-host
formatting qualified**. The component implements the decisions made after URL
parsing by the original shared `auth::endpoint`, the shared `auth::host`
formatter, and the regional endpoint construction used by Polly, Transcribe
and Bedrock. Production decisions and formatting execute in HIA machine code.

## Required integration contract

The raw input URL and every supplied parsed field **must come from one parsing
of that same raw input**. The scheme, normalized host, normalized path,
username/password/query/fragment presence, normalized port and serialized URL
must not be combined from different parses or caller guesses. A successful
admission call establishes only the original endpoint policy for those supplied
fields. It does not prove that the raw input parses to them.

This module contains no complete replacement for `url::Url::parse`.
In particular, URL syntax, IDNA, numeric IPv4 normalization, IPv6 authority
syntax, scheme normalization, default-port removal, path percent encoding,
dot-segment normalization, and serialization still need a qualified parsing
component. Calling the new APIs with fabricated components cannot qualify that
parser. The test oracle deliberately retains original parser failures without
counting them as native parser coverage.

For an admitted parsed URL, use `pc_aws_host` to create the exact host string
consumed by the frozen POST or presign construction ABI. Supply the same parsed
path to POST signing when the provider requires it. The presign ABI additionally
takes that URL's serialized form. Bedrock derives a separate model route and
canonical URI after its origin is admitted; this component covers the Bedrock
origin policy, not that later route mutation.

## Original behavior retained

The complete original `endpoint()` first parses the raw URL, then rejects any
nonempty username, any present password, any present query, any present fragment,
or a normalized path unequal to the required route. Those route checks occur
**before** the raw-string equality exception.

After route checks, the endpoint is allowed when either the raw input equals
the expected endpoint exactly, or the parsed host is a literal loopback IP and
the parsed scheme is allowed for that connection mode. HTTP mode permits
`http` and `https`; WebSocket mode permits `ws` and `wss`. Exact raw equality
retains the original generic function's behavior even when a caller supplies a
nonstandard expected URL. The three provider entrypoints construct their own
expected secure regional URLs.

Specific compatibility details include:

- Host names such as `localhost` do not satisfy the literal-loopback condition.
- The whole IPv4 block `127.0.0.0/8` is loopback.
- IPv6 loopback is the numeric address `::1`. An IPv4-mapped address such as
  `::ffff:127.0.0.1` does not satisfy Rust's IPv6 loopback predicate.
- Original host checking trims any run of either square bracket from both
  ends before parsing `std::net::IpAddr`. The native predicate retains that
  exact trimming behavior.
- An empty query or fragment is still present and causes a route rejection.
- Username admission checks whether the parsed username is nonempty.
  Presence of an `@` delimiter alone is not the original check. Password
  presence remains a separate flag.
- Numeric URL hosts such as `2130706433` can be normalized by the original URL
  parser into `127.0.0.1`. The predicate receives the normalized host; it does
  not itself implement that URL normalization.
- Host formatting copies `host_str().unwrap_or_default()` and appends a colon
  and the decimal port only when the parsed URL's `port()` is present. A
  default port already removed by parsing must not be reintroduced.

## Public ABI

All buffers are a native pointer followed by a `uint64_t` byte length. Each
foreign extent is limited to 1,048,576 bytes. Borrowed calls return
`uint64_t`: the high 32 bits are foreign-ABI status and the low 32 bits are the
HIA result. Scalar arguments below are `uint32_t`.

| Function | Arguments | Successful HIA result |
|---|---|---|
| `pc_aws_loopback_literal` | host | 1 for a literal loopback; otherwise 0 |
| `pc_aws_endpoint_admit` | raw value, expected value, required path, parsed scheme, parsed host, parsed path, flags, websocket | 0 |
| `pc_aws_regional_endpoint_size` | region, provider | output byte length |
| `pc_aws_regional_endpoint` | region, provider, output, report | output byte length |
| `pc_aws_provider_endpoint_admit` | raw value, region, parsed scheme, parsed host, parsed path, flags, provider | 0 |
| `pc_aws_host_size` | parsed host, host_present, port, port_present | formatted host byte length |
| `pc_aws_host` | parsed host, host_present, port, port_present, output | formatted host byte length |

All admission buffers and host formatting input must be valid UTF-8.
The literal predicate accepts arbitrary bytes; invalid IP text simply produces
0. Empty buffers may use null pointers. None of these entrypoints allocate
native heap memory.

### Parsed URL flags

| Bit | Meaning |
|---|---|
| 0 | Parsed username is nonempty |
| 1 | Parsed password is present |
| 2 | Parsed query is present |
| 3 | Parsed fragment is present |
| 4 | Parsed host is present |

Other bits are invalid. A missing host requires an empty host buffer. The
`websocket` argument is exactly 0 or 1. These representation checks detect
some malformed ABI inputs; they do not establish that a raw URL and its
components are consistent.

### Provider planning

| Provider | Value | Expected regional URL | Required parsed path |
|---|---:|---|---|
| Polly | 1 | `https://polly.{region}.{domain}/v1/speech` | `/v1/speech` |
| Transcribe | 2 | `wss://transcribestreaming.{region}.{domain}:8443/stream-transcription-websocket` | `/stream-transcription-websocket` |
| Bedrock | 3 | `https://bedrock-runtime.{region}.{domain}/` | `/` |

The domain is `amazonaws.com.cn` when the validated region starts with
`cn-`, and `amazonaws.com` otherwise. Planning and provider admission use
the existing native region validator. This corresponds to the providers'
connection preparation, which validates the region before endpoint admission.
A Rust config constructor can construct a string before that later validation;
this ABI does not claim to reproduce every constructor side effect.

`pc_aws_regional_endpoint` writes the URL bytes without a terminator.
Its 16-byte report consists of four little-endian `uint32_t` fields:

| Offset | Meaning |
|---:|---|
| 0 | Total URL bytes written |
| 4 | Required route offset within the output |
| 8 | Required route byte length |
| 12 | WebSocket mode, 1 only for Transcribe |

The route offset and length can be used directly as a read-only span in the
generic admission ABI. Regional expected-string comparison in the provider
admission ABI is performed in HIA without allocating a temporary URL.

### Signing-host formatting

`host_present` and `port_present` are each exactly 0 or 1. A missing host
requires an empty host buffer. A missing port requires the numeric port
argument to be zero. A present port is in 0..65535; zero is a valid present
port. The formatter preserves the parsed host bytes, including brackets in an
IPv6 `host_str()`. It appends no terminator.

Port normalization belongs to the parser. The formatter intentionally accepts
normalized host/presence inputs instead of inferring a scheme or port from
the raw URL.

### Errors and output guarantees

| HIA result | Meaning |
|---|---|
| `0x80000001` | Invalid representation, UTF-8, region, provider or scalar input |
| `0x80000002` | Output or report capacity is too small |
| `0x80000003` | User information, query, fragment or route is disallowed |
| `0x80000004` | Endpoint is neither the exact expected value nor an allowed literal-loopback endpoint |
| `0x80000005` | Formatted host would exceed the 1 MiB output bound |

A capacity, validation or foreign-ABI failure does not change any caller
buffer. Successful writers change only their reported prefix; excess output
and report capacity remains unchanged. Inputs remain unchanged.

Foreign status 1 means an extent exceeds the manifest limit; 2 means a
nonempty buffer has a null pointer; 3 means address arithmetic overflows; and
4 means a mutable extent overlaps another nonempty argument. Read-only
arguments may alias. As with all borrowed native APIs, callers remain
responsible for providing actually accessible memory for otherwise valid
pointer ranges.

## Native implementation and qualification

`generate_aws_endpoint.py` performs deterministic authoring-time expansion
of literals and explicit HIA Core operations. The checked-in assembly is
compiled directly by the pinned Hepta backend. It composes the existing
`protocol/aws_auth` validators and UTF-8 implementation. No Python, Rust,
C, URL library, DNS resolver or network operation runs in the production
endpoint algorithm.

The new native module was compiled with Hepta commit
`dafd797f12c3175241d5977166a243db51b2cea7`.
The receipt reports direct machine code with no fallback, C generation,
Rust generation, LLVM generation or external assembler. The shared binary's
runtime imports are limited to ordinary abort and byte-memory operations;
there are no allocation imports.

The 14-test native suite passed with no skips. Its source-bound oracle fixture
contains 2,123 cases and was produced by compiling the **whole unchanged**
`rust/crates/pipecat-aws-common/src/auth.rs`. The original file SHA-256 is
`5ccbe79e6ba514bcf2757c45be226041756d32fd5851fbd82061d4d0a9f82a30`.
Dependencies use the exact versions and checksums from the repository's
`rust/Cargo.lock`. The builder records source, lock, bridge, binary and
input/output transcript hashes, and checks that the source files remained
unchanged during the build.

The three provider URL constructors are also tested against their original
`format!(...)` expressions copied byte-for-byte from the original Polly,
Transcribe and Bedrock sources. Whole-file hashes, exact byte ranges and
range hashes bind these expressions to the original code.

| Qualified comparison | Cases |
|---|---:|
| Native literal-loopback result against the original Rust IpAddr expression | 1,544 |
| Native generic admission against complete original endpoint decisions after a successful parse | 516 |
| Regional planning against original provider format expressions and region validation | 39 |
| Provider admission against original provider region guard and endpoint policy | 450 |
| Native host formatting against original host() after the same parsed URL | 528 |

These rows overlap; they must not be summed into an invented count of unique
oracle inputs. Twelve parsed provider cases are rejected by the original region
guard before `endpoint()`; they are included in provider qualification but
excluded from the 516 complete endpoint comparisons. Another twelve malformed
URLs are rejected by the original parser and retained as explicit evidence
of the remaining parser boundary. They are excluded from native admission
qualification.

The suite additionally covers route rejection before exact-value exceptions,
empty query/fragment presence, user information, IPv4 and IPv6 forms, ports,
China and other regional domains, parsed numeric-host normalization, all three
provider paths, a 1 MiB host and bracket-trim input, all capacity failures,
invalid scalar inputs and UTF-8, buffer canaries, read-only aliasing, mutable
alias rejection, null/extent/address-wrap guards, successful suffix retention,
and native planning directly feeding both native admission entrypoints.
A separate decimal-port check covers 1,039 boundary and seeded values.

### Reproduction

Use a fresh output directory for each native or oracle build:

```sh
python3 -B hia/protocol/generate_aws_endpoint.py --check
python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
  --module protocol/aws_endpoint --output /absolute/new-endpoint-build
PIPECAT_HIA_BUILD_DIR=/absolute/new-endpoint-build \
  python3 -B -m unittest discover -s hia/tests \
  -p 'test_aws_endpoint_native.py' -v
python3 -B hia/tests/build_aws_endpoint_oracle.py \
  --cargo /absolute/cargo --rustc /absolute/rustc \
  --output /absolute/new-endpoint-oracle
```

The oracle builder uses `cargo build --release --offline`. Cached locked
dependencies are required. Python, Rust and third-party Rust dependencies
participate only in authoring and qualification, not native execution.

## Remaining AWS integration and ownership work

The shared crate contains `auth.rs`, `eventstream.rs` and `lib.rs`.
Its real service consumers include **Polly, Transcribe and Bedrock**. The
following table distinguishes qualified byte-level components from the
remaining service or object boundary. It is an implementation map, not a
claim that the shared crate or those providers are fully replaced.

| Original entry or responsibility | Existing HIA coverage | Remaining work |
|---|---|---|
| region(), domain(), date(), signing-name and credential validation | Frozen aws_auth primitives | Call-site composition and original error adaptation |
| encode_component(), encoded query construction | Frozen aws_auth codec | Owned string/map interface if that source-level API is retained |
| hash(), signing-key derivation, SHA-256/HMAC | Frozen crypto and signing modules | Original owned hexadecimal String API where directly required |
| signed_post_headers() | Frozen native POST signing construction | URL parsing and a native service/request adapter consuming the produced headers |
| presign() | Frozen native query merge, canonical request, signature and URL construction | Qualified parsing, Transcribe configuration/session integration and returned object lifecycle |
| endpoint() | This module's post-parse policy and provider planning | Complete URL parsing/normalization/serialization and enforcement of same-parse provenance |
| host() | This module's parsed-host/port formatting | Supply the host and port from the admitted URL's same parse |
| now() | Explicit timestamps are validated by aws_auth | Native clock read and UTC timestamp formatting; explicit timestamp injection is still required |
| AwsCredentials::new(), Clone, Eq, Debug | Byte validation and temporary independent signer copies | Persistent owned credential representation, independent clone, equality, redacted debugging and object lifecycle |
| PresignedUrl::as_str(), Clone, Debug | Caller-owned native presign output with sensitive-data metadata | Persistent object representation, clone/access lifecycle and redacted debugging adapter |
| AwsError and speech error conversion | Documented native error codes | Native service error representations, messages and conversion at each consumer |
| EventStream framing, CRC, headers and audio-message bytes | Existing protocol/aws_eventstream native exports | Streaming service/session integration and owned frame/event adapters where needed |

The original credential constructor owns access key, secret key and optional
session token strings. It validates those bytes, can be cloned and compared,
and has a fixed redacted Debug representation. Temporary field copies in a
signer do not implement that persistent credential object. Likewise, returning
a presigned byte arena does not by itself implement the original redacted
`PresignedUrl` wrapper. Caller-owned persistent arenas and direct native
owned-buffer support are possible implementation choices; neither has yet
been qualified as that complete object boundary.

Provider-specific work also remains:

- **Polly:** settings and limits validation, bounded JSON request construction,
  request/response ownership, HTTP configuration and streaming lifecycle. Its
  admitted route is `/v1/speech`; it signs that parsed path with service
  `polly`.
- **Transcribe:** language and wire-rate validation, the five service query
  inputs, session queues and WebSocket request/transport lifecycle. Its
  admitted route is `/stream-transcription-websocket`. The presign primitive
  is available but does not itself create or run a Transcribe session.
- **Bedrock:** configuration limits, model request preparation, bounded JSON,
  the later `/model/{encoded}/{converse|converse-stream}` route, its separately
  encoded canonical URI, URL path mutation checks, request ownership, retry
  policy, response decoding and streaming lifecycle. Its admitted origin
  requires the root path `/` before that model-specific route is constructed.

The next connection-level blocker is a qualified URL representation and parser
or a precisely bounded native URL subset with explicit unsupported cases.
Persistent credentials and provider request composition are independent
follow-on blocks. None of these remaining responsibilities is closed by
successful endpoint policy tests alone.
