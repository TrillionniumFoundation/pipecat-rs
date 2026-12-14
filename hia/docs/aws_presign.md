# Native AWS WebSocket presigning construction

Status: **native presign construction component qualified**. This module
implements the signing construction in the original
rust/crates/pipecat-aws-common/src/auth.rs presign function. Query merging,
sorting, encoding, canonical request construction, signing-key derivation,
SHA-256/HMAC and final signed URL concatenation execute in HIA machine code.

It takes the already-parsed URL's serialized text, host and path. URL parsing,
endpoint admission, TLS/WebSocket transport and the Transcribe service lifecycle
remain outside this component. This is not a claim that the whole AWS auth
module or any service transport has been replaced.

## Original behavior preserved

The original presign function differs from POST signing in several material
ways, all retained here:

- Region is an arbitrary UTF-8 string. This original function does not call the
  region/service validator. Empty, uppercase, Unicode, slash and control-byte
  regions are represented exactly.
- Service is fixed to transcribe.
- Five exact, case-sensitive query names are overwritten: X-Amz-Algorithm,
  X-Amz-Credential, X-Amz-Date, X-Amz-Expires and X-Amz-SignedHeaders.
- A present credential session token also overwrites X-Amz-Security-Token.
  With absent credentials token, a caller-provided parameter of that name is
  retained.
- A caller-provided X-Amz-Signature is retained in the canonical query. The new
  signature is appended again at the end of the final URL, as in the original.
- The original function does not itself reject a URL query, fragment or user
  information. It appends a question mark, generated query and signature to the
  supplied serialized URL. The component preserves that construction; endpoint
  admission belongs to its caller.
- Query keys are sorted by their original UTF-8 bytes. Keys use ordinary
  component encoding. Values double-encode equals signs as %253D. Other escaped
  bytes use uppercase percent hex, and spaces use %20.
- Expires is exactly 300; signed header names are exactly host.
- Canonical payload hash is SHA-256 of the empty byte string.

These are compatibility facts about the checked-in Rust implementation, not a
recommendation to bypass the service's endpoint or URL admission policy.

## Native dependencies

protocol/aws_presign composes protocol/aws_sigv4, which composes the frozen
SHA-256/HMAC, AWS component validation/query codec and UTF-8 modules. This new
module calls the qualified query encoder directly. Its signing operations reuse
the POST module's native range SHA/HMAC adapters and the frozen compressor.
Existing credential and timestamp validators are also reused. POST's region,
service, canonical-URI and host-header restrictions are deliberately not applied
to a presign call.

generate_aws_presign.py expands fixed literals and explicit Core operations at
build time. The generated .hia file is committed and independently compiled by
the pinned direct backend. No Python, Rust, C, OpenSSL or hosted interpreter
constructs a production query or signature. Host code provides caller buffers
and test oracles; libc provides allocation and standard byte operations.

## Public ABI

A byte buffer is a native pointer followed by a uint64_t length. Each foreign
extent is at most 1,048,576 bytes. Borrowed calls return a uint64_t with ABI
status in high 32 bits and the HIA result in low 32 bits.

| Function | Arguments | Successful result |
|---|---|---|
| pc_aws_presign_scratch_bytes | none | 4324 |
| pc_aws_presign_report_bytes | none | 80 |
| pc_aws_presign_size | fields:readbuf, components:readbuf, params:readbuf, strings:readbuf | Required output arena length |
| pc_aws_presign | fields:readbuf, components:readbuf, params:readbuf, strings:readbuf, output:mutbuf, scratch:mutbuf, report:mutbuf | 0 |

The size call performs the same input checks and query merge needed for the
result length. It does not execute hashing or HMAC. It can fail allocation and
clears/releases all temporary copies before returning.

Scalar helpers exported by composed dependencies remain in the build receipt;
they are not extra presigning operations.

### Signing field descriptor

fields is exactly 72 bytes. All words are little-endian uint32_t. Word 0 is
token_present, either 0 or 1. Word 1 must be zero. Eight offset/length pairs
start at byte 8 and address components:

| Pair | Descriptor offset | Field | Bound |
|---|---:|---|---|
| 0 | 8 | Access key | 1–256 ASCII alphanumeric bytes |
| 1 | 16 | Secret key | 1–4096 ASCII graphic bytes |
| 2 | 24 | Credential session token | Absent: zero length; present: 1–16384 ASCII graphic bytes |
| 3 | 32 | Region | UTF-8; may be empty |
| 4 | 40 | Timestamp | Exactly 16 bytes; original Chrono-compatible date validation |
| 5 | 48 | Parsed host | UTF-8 |
| 6 | 56 | Parsed URL path | UTF-8 |
| 7 | 64 | Serialized parsed URL | UTF-8 |

The caller supplies the equivalent of the original URL object's host, path and
serialized display text, including host normalization, IPv6 brackets,
non-default ports and any path escaping performed by that URL parser. The
component cannot prove that three independently supplied strings came from the
same parsed URL. Endpoint admission and component coherence are caller
obligations.

All spans must be inside components. Read-only spans can overlap. Unused bytes
are allowed. UTF-8 validation of region/host/path/URL is representation admission;
it is not URL validation. The original presign timestamp behavior includes year
0000 and seconds value 60 at otherwise valid times.

### Query descriptors

params uses the same representation as protocol/aws_auth:

- Each record contains four little-endian uint64_t words: name offset, name
  length, value offset, value length.
- Offsets address strings.
- Names and values must be valid UTF-8; names may be empty.
- Names must be unique, representing the original BTreeMap.
- Descriptor order is arbitrary. HIA sorts the final query by raw key bytes.

The input map and merged map each have a maximum of **128 records**. Fixed
field replacement is accounted before applying the merged-map bound. For
example, 128 input records including every overwritten key can still succeed
with 128 merged records.

All retained names/values and newly inserted fields are copied to a bounded
merged strings buffer. The merged strings and complete output arena each have
a 1 MiB bound. An overwritten input value can occupy a complete 1 MiB query
strings extent and still succeed when the merged output fits.

Data packaging into descriptors is the caller's only construction task. The
host is not asked to sort, percent-encode, merge fixed fields, construct signing
text or compute hashes.

## Output and report

The output arena concatenates these values, with no terminators:

1. Encoded canonical query.
2. Empty-body SHA-256 as 64 lowercase hexadecimal bytes.
3. Canonical GET request.
4. Credential scope.
5. String to sign.
6. Signature as 64 lowercase hexadecimal bytes.
7. Complete signed URL.

The query appears inside both the canonical request and final URL as well as
its own exposed span. The output extent covers every intermediate, so it can be
larger than the final URL alone.

report is 80 bytes, containing twenty little-endian uint32_t words:

| Offset | Meaning |
|---:|---|
| 0 | Total output arena length |
| 4 | Merged query record count, before appending the new signature |
| 8 | Sensitivity flag: 1, meaning authentication material |
| 12 | Reserved zero |
| 16, 20 | Encoded query offset, length |
| 24, 28 | Canonical request offset, length |
| 32, 36 | Scope offset, length |
| 40, 44 | String-to-sign offset, length |
| 48, 52 | Signature offset, length |
| 56, 60 | Complete signed URL offset, length |
| 64, 68 | Signed names offset, length; the four bytes host inside canonical |
| 72, 76 | Empty-body hash offset, length |

Offsets are relative to output and every span is within the reported total.
The sensitivity flag is data for the caller; it does not implement logging
redaction or the original PresignedUrl debug formatter. Treat the whole arena
as sensitive authentication material.

The canonical GET request uses the supplied parsed path, encoded query,
host header and its terminating blank line, host signed names and empty-body
hash. The credential scope is date/region/transcribe/aws4_request. Key derivation
matches the original HMAC chain, and the final URL is serialized URL followed
by a question mark, the query, and an appended X-Amz-Signature value.

## Bounds, failure atomicity and ownership

| HIA result | Meaning |
|---:|---|
| 0 | Presign construction succeeded |
| 0x80000001 | Invalid descriptor, credentials, timestamp, UTF-8 or query map |
| 0x80000002 | Output, scratch or report capacity too small |
| 0x80000003 | Input/merged query count, merged byte size or output size exceeds the component bound |
| 0x80000004 | Native temporary allocation failed |

For the size function an ordinary non-error result is the required arena
length, up to 1 MiB.

Every error leaves **all caller buffers unchanged**, including scratch and
report. The HIA function first validates spans, creates eight native field
copies, validates/merges the query, allocates two native merge buffers, and
checks the final result size and caller capacities. Only then does it begin
writing caller output.

All allocated owners are released on every return path. Copies containing
field/query material are cleared before release, including semantic and
capacity rejection after copying. Allocation failures before copying release
the zero-initialized owners that did succeed. Caller inputs are never altered.

Success writes exactly the required output prefix, the first 80 report bytes
and the first 4324 scratch bytes. Unused tails are preserved. Scratch is erased
before returning. The scratch layout remains the frozen signing layout:
192 bytes of SHA/HMAC work, 32 bytes of derived key, and up to 4100 bytes for
AWS4 plus secret key.

Eight field copies and two merged-query allocations are statically bounded
by the field spans, 128-record cap and 1 MiB merge cap. There is no unbounded
request-driven allocation or callback to a hosted implementation.

Mutable foreign ranges must be disjoint from every other nonempty range.
Read-only ranges may alias. Native guards reject oversize extents, nonempty
null ranges, address wrap and mutable overlap before entering HIA. Pointer
liveness and concurrent access remain the foreign caller's responsibility.

Observable scratch/owner clearing is qualified; no constant-time, register
erasure, secret-stack erasure, side-channel resistance, self-hosted compiler,
transport replacement or whole-service completion is claimed.

## Qualification evidence

build_aws_presign_oracle.py copies the entire unchanged original auth.rs into
an independent Rust test crate and calls its public presign function. The
bridge records the original parsed host/path/serialized URL, complete signed
URL and redacted debug result. It never substitutes a rewritten Rust/Python
signing implementation for the original.

The original Cargo.lock is reused, with Chrono 0.4.45, HMAC 0.12.1, SHA2 0.10.9,
URL 2.5.8 and Reqwest 0.12.28 explicitly pinned. Every dependency's name,
version, source and checksum is checked against that lock. Source, bridge,
artifact and exact input/output transcript hashes are included in the fixture
receipt and checked by the native tests.

**14 native tests passed, with no skipped tests.** The suite qualifies:

- **346 full original Rust cases**: 328 successful URLs and 18 rejections.
  Cases include unrestricted regions, token absence/presence, all fixed
  overwrites, retained token/signature parameters, unusual original URL
  components, IDNA/IPv6/ports, UTF-8 sorting and encoding, large credentials,
  final 128-record maps and deterministic random inputs.
- **128 extra padding cases** varying region, query value and key lengths.
- All exposed query/canonical/scope/string-to-sign/signature/URL bytes checked
  against independent standard-library percent encoding and SHA-256/HMAC.
- Exact 1 MiB output success, one-byte-over rejection, maximum credential
  limits and a 1 MiB overwritten input query value.
- Input/final record caps, merged bytes, malformed offsets, duplicate keys,
  invalid UTF-8, foreign-pointer/extent/alias guards, canaries and tail
  preservation.
- **20 allocator faults**, one for each of ten allocation attempts in both
  size and signing calls. A test-only libc interposer confirms all owners are
  released and copied material is cleared. Semantic/capacity failures after
  copying and normal success are observed separately.

The C allocator interposer is only a test harness; it never constructs a query
or computes crypto and is absent from the production artifact. The production
build uses the direct HIA backend with no C/Rust/LLVM/assembler fallback.
The original Rust oracle and Python reference are independent test processes.

### Reproduction

Select the compiler pinned by hia/toolchain.lock.json. The allocator fault
test additionally requires Linux glibc and cc or gcc for its test interposer.

    python3 -B hia/protocol/generate_aws_presign.py --check
    python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
      --module protocol/aws_presign --output /path/to/new-presign-build
    PIPECAT_HIA_BUILD_DIR=/path/to/new-presign-build \
      python3 -B -m unittest discover -s hia/tests -p 'test_aws_presign_native.py' -v

Regenerate the full-original fixture using a fresh directory and cached pinned
dependencies:

    python3 -B hia/tests/build_aws_presign_oracle.py \
      --output /path/to/new-original-presign \
      --cargo /path/to/pinned/cargo --rustc /path/to/pinned/rustc

The original build runs offline and validates its dependency lock. Host-only
oracles are not part of the migrated production behavior.

## Remaining route work

A caller must supply coherent parsed URL components, apply the service's
endpoint policy, preserve output sensitivity, connect to the WebSocket
transport and implement the Transcribe service's streaming lifecycle.
Those tasks, and the URL parser itself, are separate from this qualified
presigning construction component.
