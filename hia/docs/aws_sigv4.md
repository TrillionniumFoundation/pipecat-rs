# AWS SigV4 POST signing construction

Status: **native POST construction component qualified**. This module reconstructs
the signing work performed by the original
rust/crates/pipecat-aws-common/src/auth.rs signed_post_headers function. It
produces canonical request bytes, credential scope, string to sign, signature,
authorization value, and sorted signed header values. It derives signing keys
and runs all hashing and HMAC operations in HIA machine code.

The component takes the host **already produced by the original URL layer's
auth::host(url) operation**, plus the caller's raw canonical URI. URL parsing,
default port normalization, endpoint admission, user information, query and
fragment rejection, HTTP transport, header redaction, and WebSocket presigning
remain outside this ABI. Success is not evidence that those remaining routes
have been replaced.

## Native implementation and dependencies

aws_sigv4.hia composes the frozen crypto/sha256 and protocol/aws_auth modules;
the latter composes protocol/utf8. Existing credential, region, service and
timestamp checks are called directly. Eight exact-length native field copies
make those existing whole-buffer checks reusable behind the pinned foreign
ABI's eight-range limit.

Private range adapters feed the frozen SHA-256 initialization, compression,
padding-length writer and HMAC key-pad functions. They support the output arena
and an internal secret-key prefix without calling a host hash implementation.
The production path does not invoke Python, Rust, C, OpenSSL, a subprocess or
an interpreter for signing. Its native runtime uses allocation/free and
byte-copy/fill support allowed by the pinned compiler.

generate_aws_sigv4.py is a deterministic build-time macro writer for HIA source
and fixed byte literals. The committed .hia is the compiled source; the generator
is unnecessary for signing. Its --check option verifies exact regeneration.
The build receipt binds the complete composed source and each dependency.

## Public functions

All byte buffers use the repository's borrowed-byte C ABI: a pointer followed
by a uint64_t byte length. Each extent is at most 1,048,576 bytes. A borrowed
call returns a uint64_t: high 32 bits are ABI status, low 32 bits are the HIA
result. The caller keeps every allocation live for the entire call.

| Function | HIA arguments | Success result |
|---|---|---|
| pc_aws_sigv4_scratch_bytes | none | 4324 |
| pc_aws_sigv4_report_bytes | none | 80 |
| pc_aws_sigv4_post_size | fields:readbuf, strings:readbuf | Required output arena bytes |
| pc_aws_sigv4_post | fields:readbuf, strings:readbuf, body:readbuf, output:mutbuf, scratch:mutbuf, report:mutbuf | 0 |

post_size validates component inputs and includes every exposed intermediate
and header in its length. Body length does not affect output size because its
digest is always 64 lowercase hexadecimal bytes. It allocates and clears the
same eight native field copies used for validation. It does not hash a body.

Scalar helpers from composed dependencies remain visible in the build receipt.
They are not additional SigV4 operations.

### Field descriptor

fields must contain exactly **72 bytes**, with all integers little-endian
uint32_t. The first word is token_present (0 or 1); the second must be zero.
Eight (offset, length) pairs follow at byte 8. Offsets address strings.

| Pair | Descriptor byte offset | Value | Bound and representation |
|---|---:|---|---|
| 0 | 8 | Access key | 1–256 ASCII alphanumeric bytes |
| 1 | 16 | Secret key | 1–4096 ASCII graphic bytes |
| 2 | 24 | Session token | Absent: zero length; present: 1–16384 ASCII graphic bytes |
| 3 | 32 | Region | 1–63 lowercase ASCII letters, digits or hyphens; no edge hyphen |
| 4 | 40 | Service | 1–63 lowercase ASCII letters, digits or hyphens; edge hyphens allowed |
| 5 | 48 | Timestamp | Exactly 16 bytes, validated by the qualified AWS timestamp primitive |
| 6 | 56 | Parsed host | UTF-8 header-value-compatible bytes; may be empty |
| 7 | 64 | Raw canonical URI | UTF-8, starts with slash, contains no CR, LF, question mark or hash |

Every span must be fully inside strings. Read-only spans may overlap, and
unused bytes in strings are permitted. The body is separate, so its complete
1 MiB ABI limit is available. Descriptors contain no native pointers.

The descriptor is data packaging only. It does not ask the host to canonicalize,
encode, concatenate signing text, derive keys or compute a digest.

Timestamp validation follows the original repository's locked Chrono version,
including year 0000 and seconds value 60 at otherwise valid times. The raw
canonical URI is preserved exactly; it is not URL-encoded, normalized or
replaced with the parsed URL's path. The original signing function permits
valid UTF-8 control bytes in this URI other than CR/LF; this component preserves
that construction behavior.

### Caller obligations at the URL boundary

Supply the host text that the URL layer would use: normalized host plus an
explicit non-default port where applicable. IPv6 brackets and default-port
normalization belong to that URL layer. The caller must enforce the original
URL query, fragment, username and password restrictions, and any endpoint
policy required by the AWS service.

The component accepts UTF-8 host bytes passing the original header-value byte
class: HTAB, or bytes at least 0x20 other than 0x7f. This is not a URL parser or
an endpoint allowlist.

## Output and report

The output arena concatenates these values, without terminators:

1. Body SHA-256 as 64 lowercase hexadecimal bytes.
2. Canonical POST request.
3. Credential scope.
4. String to sign.
5. Signature as 64 lowercase hexadecimal bytes.
6. Authorization header value.
7. Sorted header block.

The header block uses name:value followed by LF, sorted by lowercase name bytes.
It includes authorization, content-type, host, x-amz-content-sha256, x-amz-date,
and the optional x-amz-security-token. It is a value interchange format; an HTTP
adapter applies its own wire framing.

The 80-byte report contains twenty little-endian uint32_t values:

| Report offset | Meaning |
|---:|---|
| 0 | Total output arena bytes |
| 4 | Header count: 5 or 6 |
| 8 | Sensitivity flags: bit 0 authorization, bit 1 session token |
| 12 | Reserved zero |
| 16, 20 | Canonical request offset, length |
| 24, 28 | Scope offset, length |
| 32, 36 | String-to-sign offset, length |
| 40, 44 | Signature offset, length |
| 48, 52 | Authorization value offset, length |
| 56, 60 | Sorted header block offset, length |
| 64, 68 | Signed header names offset, length |
| 72, 76 | Body hash offset, length |

Offsets are relative to the output arena. The signed-names span points inside
the canonical request rather than duplicating those bytes. All spans are
bounded by the reported total length.

The sensitivity flags preserve the original HeaderMap distinction. They do
not automatically suppress logging, implement redacted debug output or make
the arena safe to print. Treat the complete output arena as authentication
material and apply header sensitivity when constructing the HTTP request.

## Exact signing construction

Canonical headers use the original BTreeMap order. The canonical POST request
contains the raw URI, an empty query, all unsigned header records, a blank line,
semicolon-joined header names and the body hash. A present session token
participates in both header values and signed names.

The credential scope is date/region/service/aws4_request. HMAC derivation uses
AWS4 followed by the secret key, then the eight-byte date, region, service and
aws4_request in sequence. The final signature is HMAC over the original
AWS4-HMAC-SHA256 string to sign, including lowercase hexadecimal SHA-256 of
the canonical request. Authorization punctuation and spacing match auth.rs
byte-for-byte.

The original Polly fixture yields:

    a5b8fbe19200b38348ce654d270277b2996cfeedccba4648c91bc9d51970b3c4

This is public test-fixture authentication material, not a live credential.

## Capacity, ownership and rejection

HIA result codes, when ABI status is zero:

| Result | Meaning |
|---:|---|
| 0 | POST construction succeeded |
| 0x80000001 | Invalid descriptor or signing component |
| 0x80000002 | Output, scratch or report capacity too small |
| 0x80000003 | Required output arena exceeds 1 MiB |
| 0x80000004 | Native field-copy allocation failed |

For post_size, an ordinary non-error result is the required arena length.
The maximum successful length is 1 MiB.

Every error leaves **all caller buffers unchanged**, including scratch and
report. Field-span guards run before copying. Native allocation failures release
all owners that were successfully allocated. Once fields have been copied,
every return path clears those owners before release, including semantic and
capacity errors. Caller input credentials are never modified.

A successful call overwrites exactly the required output prefix, the first
80 report bytes and the first 4324 scratch bytes. Output/report/scratch suffixes
remain unchanged. Scratch is cleared before success returns.

| Scratch range | Use |
|---|---|
| 0–191 | SHA-256/HMAC work area |
| 192–223 | Current derived key / final digest |
| 224–4323 | Up to 4100 bytes for AWS4 plus secret |

Temporary field storage is bounded by the admitted lengths: six fields have
fixed small limits; host/URI are each bounded by the 1 MiB input span and the
final arena limit. No request-triggered unbounded allocation or host callback
exists.

Mutable foreign ranges must be disjoint from every other nonempty input or
output range. Read-only ranges may alias. The native wrapper rejects oversize
extents, null pointers for nonempty ranges, address overflow and mutable
overlap before running HIA. These numeric checks do not authenticate arbitrary
native pointers; the caller still owns allocation liveness.

Scratch and temporary-owner erasure are qualified observable buffer behavior.
This module makes no constant-time, register-erasure, secret-stack-erasure,
side-channel resistance, self-hosted toolchain or full AWS service replacement
claim.

## Qualification

The executable is emitted by the pinned direct HIA x86-64 backend. The module
build has no C, Rust, LLVM or assembler code-generation fallback. Host tools
build the artifact and execute test oracles only.

build_aws_sigv4_oracle.py copies the **entire unchanged original auth.rs** into
an independent Rust test crate. The bridge invokes its public credential
constructor and signed_post_headers, then records the original parsed host,
every sorted header name/value, sensitivity flags and rejection outcomes.
No extracted or reimplemented signing function serves as this original oracle.

The builder reuses rust/Cargo.lock, pins Chrono 0.4.45, HMAC 0.12.1, SHA2 0.10.9,
URL 2.5.8 and Reqwest 0.12.28, and verifies every resolved dependency's name,
version, source and checksum against the original lock. The checked-in fixture
records original source/lock/bridge/artifact digests and exact input/output
transcript digests.

Current evidence:

- **13 native tests passed**, with no skipped tests.
- **381 original Rust cases** matched: 342 successful header maps and 39 rejected
  inputs. Cases cover tokens, normalized ports, IPv6, IDNA, empty parsed host,
  raw Unicode/control-byte URI behavior, calendar edges, maximum credentials,
  full 1 MiB body and deterministic random inputs.
- **260 additional body/key padding cases**, plus maximum-body/credential
  composition, compare every arena value to independent Python standard-library
  SHA-256/HMAC construction.
- The exact **1 MiB output boundary** succeeds; one byte above rejects atomically.
- Canary, tail-preservation, malformed-descriptor, invalid UTF-8, capacity,
  native ABI extent/null/overflow/alias, read-only alias and reuse checks pass.
- **16 allocator fault cases** reject each of eight allocation attempts in both
  size and signing calls. A test-only C libc interposer observes zero outstanding
  owners and zero uncleared frees. It also checks semantic/capacity rejection
  after credential copies and normal success. It performs no signing or crypto
  and is absent from the production artifact.

The independent stdlib oracle also validates every exposed canonical request,
scope, string to sign and signature. The original Rust oracle independently
anchors final header behavior.

### Reproduction

Use the compiler selected by hia/toolchain.lock.json. The allocator fault test
also requires Linux glibc and a C compiler (cc or gcc); that compiler builds
only the test interposer, not the production signer:


    python3 -B hia/protocol/generate_aws_sigv4.py --check
    python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
      --module protocol/aws_sigv4 --output /path/to/new-native-build
    PIPECAT_HIA_BUILD_DIR=/path/to/new-native-build \
      python3 -B -m unittest discover -s hia/tests -p 'test_aws_sigv4_native.py' -v

Regenerate original Rust evidence in a fresh directory with its pinned
dependencies already cached:

    python3 -B hia/tests/build_aws_sigv4_oracle.py \
      --output /path/to/new-original-oracle \
      --cargo /path/to/pinned/cargo --rustc /path/to/pinned/rustc

The original oracle build uses --offline. Its dependency receipt must match
the original lock. Missing cache entries are a dependency setup issue, not
permission to replace the original oracle with a stdlib implementation.

## Remaining integration

This component does not construct an HTTP client, connect to AWS, perform an
ambient credential lookup, parse URLs, admit service endpoints, implement the
Polly or Transcribe service lifecycle, or build WebSocket presigned URLs.
Callers still need to connect signing output to request construction and
preserve header sensitivity. Those routes are separate migration work.
