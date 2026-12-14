# Native AWS authentication primitives

`protocol/aws_auth.hia` implements the bounded credential, signing-name,
timestamp and component/query-formatting boundary from
`rust/crates/pipecat-aws-common/src/auth.rs`. Validation, Gregorian date
arithmetic, byte encoding and sorted query construction execute in direct HIA
machine code. The only HIA dependency is `protocol/utf8`; the runtime module
does not invoke Rust, Python, a host date parser or a host encoder.

This module validates borrowed credential fields. It does not create an owned
credential object, consult ambient credentials, read the clock, parse URLs,
admit service endpoints, compute signatures or send requests. Those operations
have separate integration boundaries. The original credential and presigned-URL
redacted Debug types are not represented by these buffer operations.

## Preserved original behavior

### Credentials and signing names

| Field | Accepted bytes and length |
|---|---|
| Access key | 1–256 ASCII letters or digits |
| Secret key | 1–4096 ASCII graphic bytes, `0x21` through `0x7e` |
| Present session token | 1–16384 ASCII graphic bytes |
| Region | 1–63 lowercase ASCII letters, digits or hyphens; no leading/trailing hyphen |
| Service | 1–63 lowercase ASCII letters, digits or hyphens |

The service rule deliberately allows a leading/trailing hyphen, including the
single byte `-`. The original private `region_validate_service` imposes that
rule after validating the region. The HIA module exposes individual region and
service checks as well as the combined check.

`token_present` is exactly 0 or 1. A zero flag requires an empty token buffer;
a one flag requires a valid nonempty token. The empty-buffer condition for an
absent token makes the foreign representation unambiguous. No credential bytes
are retained or returned in error messages.

Domain selection preserves the original prefix rule: a valid UTF-8 string
starting with `cn-` selects `amazonaws.com.cn`; every other valid UTF-8 string
selects `amazonaws.com`. Domain selection does not invoke region validation.
For example, `cn-` selects the China suffix even though it is not a valid
region. Callers that require a region must validate it separately.

### Timestamp profile

The original `date` helper requires exactly 16 ASCII bytes in
`YYYYmmddTHHMMSSZ` form and then delegates to repository-pinned
`chrono 0.4.45`. HIA reproduces the accepted language using explicit integer
arithmetic:

- Exactly four year digits, including year 0000.
- Gregorian month lengths and leap years: divisible by 4, except centuries
  not divisible by 400.
- Hour 00–23 and minute 00–59.
- Second 00–60. The original parser accepts 60 at any otherwise valid hour and
  minute, including `20240229T000060Z` and `20240229T123460Z`.
- Uppercase literal T and Z; no offsets, fractional seconds, appended bytes,
  non-ASCII digits or embedded NULs.

The second-60 behavior comes from measured original code, not a restriction to
a published leap-second schedule. `pc_aws_timestamp_date` validates the full
timestamp and copies its first eight bytes. It does not supply a current time.

### RFC3986 component encoding

ASCII letters, digits, hyphen, underscore, dot and tilde pass through.
Every other UTF-8 byte becomes uppercase `%HH`; slash is data and becomes
`%2F`. Input must be valid UTF-8, matching the original Rust `&str` interface.

`double_equals = 1` emits `%253D` for each input equals sign. Other bytes
follow the same rule as mode 0. This is the original AWS query-value rule,
not a second encoding pass over every escape. The mode must be 0 or 1.

### Bounded query assembly

The query operation implements the exact formatting statement in the original
`presign`: iterate the unique map in ascending raw UTF-8 key-byte order,
encode keys in mode 0 and values in mode 1, insert equals signs and join with
ampersands. Empty keys and values are valid. No Unicode normalization occurs.

The caller supplies up to 128 unique key/value descriptors. Duplicate keys are
invalid because the descriptor list represents an already-constructed unique
map. A zero-entry map produces an empty query. The implementation uses bounded
selection without allocation or host sorting.

This operation only formats the supplied map. It does not insert
`X-Amz-Algorithm`, credentials, dates, expiry or tokens, overwrite reserved
parameters as the original `presign` does, construct a complete canonical
request, append a signature or return a presigned URL.

## Calling convention and capacity

Each logical readbuf/mutbuf parameter expands to a pointer and uint64 byte
length. Borrowed exports return a uint64 with foreign-buffer ABI status in
high32 and the HIA Core result in low32. Check high32 first.

| ABI status | Meaning |
|---:|---|
| 0 | HIA function ran |
| 1 | A borrowed extent exceeds 1 MiB |
| 2 | Nonempty extent has a null pointer |
| 3 | Pointer-plus-length overflows |
| 4 | Mutable extent overlaps another nonempty extent |

The caller supplies live allocations, keeps inputs immutable for the duration
of the call and does not overlap mutable storage with any other nonempty
argument. Read-only arguments may overlap. Unaligned byte ranges are supported.
Numeric pointer checks do not establish allocation provenance.

| Core result | Meaning |
|---:|---|
| `0x80000001` | Invalid field, flag, timestamp, UTF-8, descriptor or duplicate key |
| `0x80000002` | Insufficient output capacity |
| `0x80000003` | Query contains more than 128 entries |

All output operations validate their complete inputs and required capacity
before writing. Rejected calls leave the whole output unchanged. Successful
calls preserve unused output bytes. The size queries validate their inputs
and return the required encoded length; the required length can exceed the
1 MiB output profile without allocating it. Such a result cannot be emitted
as a single borrowed output in this profile.

| Export | Logical parameters | Success result |
|---|---|---|
| `pc_aws_credentials_validate` | access readbuf, secret readbuf, token readbuf, token_present u32 | 0 |
| `pc_aws_region_validate` | source readbuf | 0 |
| `pc_aws_service_validate` | source readbuf | 0 |
| `pc_aws_signing_names_validate` | region readbuf, service readbuf | 0 |
| `pc_aws_timestamp_validate` | source readbuf | 0 |
| `pc_aws_timestamp_date` | source readbuf, output mutbuf | 8 copied bytes |
| `pc_aws_domain` | region readbuf, output mutbuf | 13 or 16 bytes |
| `pc_aws_component_encoded_size` | source readbuf, double_equals u32 | Required bytes |
| `pc_aws_component_encode` | source readbuf, double_equals u32, output mutbuf | Written bytes |
| `pc_aws_query_encoded_size` | descriptors readbuf, strings readbuf | Required bytes |
| `pc_aws_query_encode` | descriptors readbuf, strings readbuf, output mutbuf | Written bytes |

All Core results are uint32. The descriptor input is exactly a multiple of 32
bytes, with four little-endian uint64 words in each row:

1. Key offset within the strings buffer.
2. Key byte length.
3. Value offset within the strings buffer.
4. Value byte length.

Ranges are checked without addition wraparound. Selected read-only ranges may
overlap. Only selected ranges require UTF-8; unused bytes in the strings
buffer are not interpreted. Output contains no NUL terminator.

## Qualification and retained original observations

The default suite runs the emitted HIA library and asserts the direct-machine
code receipt. It checks every byte class for credentials and signing names,
exact field lengths, arbitrary UTF-8, unreserved and escaped bytes, both equals
modes, sorted/duplicate/empty query keys, 220 generated maps, 128/129-entry
limits, exact 1 MiB outputs, oversized required-length queries, invalid
descriptors, canaries, unchanged input/output tails, failure atomicity and
borrowed-buffer guards.

Timestamp qualification is mandatory even without a Rust installation.
`tests/data/aws_auth_original.json` records output digests from actual original
Rust observations. Tests deterministically regenerate every input and compare
HIA result digests and acceptance counts. The fixture binds the original
source, original Cargo.lock and test bridge.

| Retained profile | Observations | Original accepted |
|---|---:|---:|
| All 10000 four-digit years, selected calendar boundaries | 60000 | 22425 |
| Complete 400-year Gregorian cycle, months 0–13, days 0–32 | 184800 | 146097 |
| Hour 0–24, minute 0–60, second 0–61 | 94550 | 87840 |
| Every byte value at every timestamp position, truncations/appends | 4114 | 85 |
| Total | 343464 | 256447 |

The digest profile is reproducible evidence for these enumerated inputs; it is
not a proof over arbitrary execution environments.

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_aws_auth_native.py
```

The optional live oracle builder extracts exact unchanged source spans for
credentials, region, domain, date, component encoding and signing-name
validation. It also extracts the exact original query-formatting statement
inside `presign` and wraps it with a test-only map adapter. Original function
bodies are not rewritten. It builds against `chrono 0.4.45` with the original
`clock` feature and disabled default features, using versions and package
checksums from the original Cargo.lock. Source span offsets/hashes, toolchain,
dependency graph and artifact hash are recorded in the receipt.

```sh
python3 -B hia/tests/build_aws_auth_oracle.py \
  --output /tmp/pipecat-auth-original \
  --cargo /path/to/cargo --rustc /path/to/rustc

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
PIPECAT_AWS_AUTH_ORACLE=/tmp/pipecat-auth-original/libaws_auth_oracle.so \
  python3 -B hia/tests/test_aws_auth_native.py
```

The builder uses offline Cargo; the original locked dependencies must already
be cached. To regenerate retained timestamp observations into a new file:

```sh
python3 -B hia/tests/generate_aws_auth_original.py \
  --oracle /tmp/pipecat-auth-original/libaws_auth_oracle.so \
  --output /tmp/aws_auth_original.json
```

The implementation run passed all 11 tests, zero skips, with 346926 paired
calls against the actual original Rust functions/query statement. This includes
all 343464 retained timestamp observations. The original oracle used
`rustc 1.98.0 (88d9e12ae 2026-08-18)`; Rust is test-only and is never linked
into the application module. This qualification covers the described bounded
auth primitives. Endpoint parsing, clock acquisition, complete signing/presign
composition, secret ownership and HTTP/TLS/provider integration have separate
completion criteria.
