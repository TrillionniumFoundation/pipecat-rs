# Native Bedrock S3 URI admission

`services/bedrock_s3_uri` implements the S3 URI acceptance predicate used by the
original [Bedrock media adapter](../../rust/crates/pipecat-aws-bedrock/src/adapter.rs).
For content beginning with the exact `s3://` prefix, the original adapter parses
the URI with `url::Url`, requires a host, and rejects nonempty username,
password, query, or fragment components. On success it places the original
input string in `source.s3Location.uri`.

This HIA module performs that predicate directly on a borrowed UTF-8 span. It
does not allocate, normalize, rewrite, fetch, or retain the URI. The enclosing
media owner retains the original MIME ordering and copies the unchanged span
into its output body.

## Entry and result

```text
pc_bedrock_s3_uri_validate(
    source: readbuf, offset: u32, length: u32
) -> u32
```

The selected span is `source[offset : offset + length]`. The whole borrowed
extent is at most 1 MiB. Offset and length are widened before addition, checked
against the extent, and required to include at least the five prefix bytes.
The selected span must contain complete valid UTF-8 and begin with the exact
ASCII bytes `s3://`.

Only the selected span receives UTF-8 and URI validation. Other bytes in the
pool may contain invalid UTF-8, query markers, NUL bytes, or unrelated data.
Unaligned addresses and offsets are supported. The input is never changed.

| Core result | Meaning |
|---|---|
| 0 | The original S3 branch accepts this URI |
| 0x80000f01 | Invalid span, selected UTF-8, or exact branch prefix |
| 0x80000f10 | Original `invalid request: invalid Bedrock S3 URI` outcome |

The first error is native admission for this borrowed interface. It must not be
presented as an original URI error. A differently cased or absent prefix does
not enter the original adapter's S3 branch.

The foreign wrapper returns a `u64`, with foreign ABI status in the high 32 bits
and the Core result in the low 32 bits. It rejects an extent above 1 MiB,
nonempty null pointers, and address wrap before Core executes. The caller must
provide a live allocation; numeric range checks do not validate arbitrary
addresses. This read-only interface has no mutable range or output buffer.

## Matching the original parser

The implementation was reviewed against `url` 2.5.8's `parser.rs` and `host.rs`
at upstream commit
[`d6ea13c5f8e7e6e627f6390161b3e185bda5e5ce`](https://github.com/servo/rust-url/tree/d6ea13c5f8e7e6e627f6390161b3e185bda5e5ce).
The original dependency receipt binds `url` version 2.5.8 and crate checksum
`ff67a8a4397373c3ef660812acab3268222035010ab8680ec4215f38ba3d0eed`.
The upstream [MIT notice](../licenses/url-MIT.txt) is retained byte for byte.

The parser behavior relevant to this predicate includes these details:

- S3 is a non-special URL scheme. Ordinary hosts use the opaque-host rules;
  strings resembling numeric IPv4 hosts are not subjected to special-scheme
  IPv4 normalization or address validation.
- ASCII tab, LF, and CR characters are ignored by URL parsing. Trailing ASCII
  C0 controls and spaces are trimmed for parsing. The accepted original string
  still includes those characters in the prepared body.
- Both an empty `@` user-info prefix and an empty `:@` prefix can produce empty
  credentials. Other effective user-info is rejected by the Bedrock predicate.
- Opaque hosts preserve the original parser's forbidden-character rules.
  Percent sequences and Unicode use those rules, without adding a separate
  S3 bucket-name policy.
- Bracketed hosts receive IPv6 syntax checks, including at most one compressed
  group and decimal IPv4 tails. IPv4 tail octets reject leading zeros and
  values above 255.
- Ports accept decimal values through 65535, including arbitrarily long
  leading-zero sequences within the borrowed limit. Empty ports follow the
  original parser behavior. Invalid digits and overflow fail.
- Any actual query or fragment component is rejected. Encoded delimiters in
  a host or path are not treated as literal `?` or `#` by this predicate.

The native implementation uses bounded byte scans and fixed-width integer
state. Admission and trailing-control handling precede query/fragment checks.
The authority path checks effective credentials, opaque or bracketed host
syntax, and port characters. The URI remains immutable throughout. Source
review and the original differential corpus found no correctness change
necessary in the supplied generator.

## Original observations and source binding

The test oracle calls the complete unchanged original
`pipecat_aws_bedrock::adapter::prepare`. Each probe constructs one user message
containing an `application/pdf` File with the candidate URI, a fixed valid
model, and non-streaming mode. It does not call a reimplemented Python URL
parser or copied Bedrock reference function.

On every original success the recorder compares the actual prepared
`body.messages[0].content[0].document.source.s3Location.uri` with the input
string, without normalization. It retains that URI and the SHA-256 of the exact
original `serde_json::to_vec` body bytes. On failure it accepts only the exact
original S3 error; a schema, MIME, model, or other adapter failure aborts the
recording instead of being relabeled as a URI rejection.

The retained fixture binds the recorder source, the independent corpus source,
all input labels and URI bytes, complete request-wire hashes, observations,
execution counts, and the full original Bedrock build receipt. The receipt must
also equal the already verified full-body fixture's receipt. It includes the
115 original source files, bridge/builder/case hashes, original dependency
identities, compiler identity, and compiled shared-library hash.

That Rust 1.99.1 library was produced by GitHub Actions run `49457904832`, commit
`06d8dd93c32f974e53ffa7c516afbf4b32a99cb1`, tree
`a1a78f7380f18918d1e50916e8b9625dbc743137`. Its source-bound envelope and artifact
digests were verified before local use. No original dependency becomes part of
the production S3 predicate.

| Corpus group | Inputs | Original accepts | Original S3 errors |
|---|---:|---:|---:|
| Existing independent primary corpus | 6,240 | 2,770 | 3,470 |
| Additional independent authority/address mutations | 2,622 | 1,390 | 1,232 |
| Exact 1 MiB host, all-zero port, and path | 3 | 3 | 0 |
| Total | **8,865** | **4,163** | **4,702** |

Recording executed 17,730 original `prepare` calls and checked unchanged URI
witnesses for all 4,163 successes. Every failure was the original S3 error.
The three maximum-size probes cover a long opaque host, a decimal port made
entirely of zeros, and a long path; each original result retains the entire
1 MiB input string.

## Validation and reproduction

All eight native tests passed with fresh original execution in 5.789 seconds.
They replayed all 8,865 retained observations, made 17,730 additional real
original `prepare` calls, and made 9,265 counted native calls. There were zero
status or URI-witness differences.
All eight tests also passed in 4.665 seconds with the original-oracle
environment variable removed, making zero Rust calls in retained-evidence mode.

Separate controls cover every short prefix and span edge, widened-offset
overflow inputs, malformed UTF-8 inside the span, invalid UTF-8 and delimiters
outside it, unaligned borrowed bases and offsets, all foreign range guards, and
the three exact 1 MiB boundaries. Mutation controls reject changed URI
witnesses, error text, body hashes, execution counts, source hashes, and original
binary identity. The only dynamic undefined symbol in the native shared
library is `abort`; there are no allocator or hosted-runtime imports.

```sh
python3 -B hia/services/generate_bedrock_s3_uri.py --check
PIPECAT_HEPTA_ROOT=/absolute/Hepta-pinned \
python3 -B -m unittest discover -s hia/tests \
  -p test_bedrock_s3_uri_native.py -v
```

For fresh comparisons, set `PIPECAT_BEDROCK_BODY_ORACLE` to the verified original
`libbedrock_body_original.so` with its adjacent build receipt. To regenerate the
fixture after changing the recorder or corpus, execute the real library:

```sh
PIPECAT_BEDROCK_BODY_ORACLE=/absolute/libbedrock_body_original.so \
python3 -B hia/tests/test_bedrock_s3_uri_native.py \
  --record-original hia/tests/data/bedrock_s3_uri_original.json.gz
```

The suite validates retained evidence when that environment variable is absent.
There is no generated or fallback reference answer.

The assembled native closure has 7 functions, 658 lines, and 25,249 bytes. Its
shared library is 42,656 bytes. No compiler limit was changed.

| Artifact | SHA-256 |
|---|---|
| Generated HIA | `ecb15529fcae4a8164c9c7b3d0a34770168bf48d38aac11fbe896fe53f9eb83c` |
| ABI | `e1f27af17c2d7dc36c7de2d38f0aee442028426c2eff7abbc5a414aca123a94c` |
| Assembled closure | `4cfe993c5888bcf5b2128e27166a526d0efd796bfaeeb6b68ceea1d5b2601864` |
| Native shared library | `9c9cf7d25ff8b0962efa1bf306bca01a70542551ed59ebd50031c1c3a245c990` |
| Retained S3 fixture | `bea06e72f82cbb55aacf9d5d3ac56f66bcbd8543c31b857e10ffab7533e8a067` |

These observations qualify the original S3 URI branch within the stated span
profile. The module does not implement general URL serialization, S3 network
access, MIME selection, complete body construction, or a provider session.
