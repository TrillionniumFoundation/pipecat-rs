# Native CompletionRequest admission from Value

`services/completion_request_value` admits the original
[`CompletionRequest`](../../rust/crates/pipecat-services/src/types.rs) schema from
the borrowed [Value forest](value_forest.md). It validates the complete nested
`LlmSettings`, `ServiceSettings`, every `Setting<T>` payload, and
`UserTurnCompletionConfig`. A successful result publishes the existing
[128-byte Bedrock settings input](bedrock_settings.md) and the selected Context
index with its required extraction sizes.

The production path is HIA Core v8 emitted directly as Linux x86-64 machine
code. Integer-only binary64 conversion handles original `u64` and `i64` Numbers
used as `f64` fields. It has no Rust, Python, JSON library, or provider callback.
Hosted tools generate source, compile it, construct tests, and run the separate
original Rust oracle.

## Entry and borrowed lifetime

```text
pc_completion_request_value_extract(
    values: readbuf, value_strings: readbuf, root: u32,
    fields: mutbuf, metadata: mutbuf
) -> u32
```

All borrowed extents are at most 1 MiB. `root` selects a subtree within a
completely validated forest; unrelated roots and subtrees also receive forest
admission. Input strings, object indices, and the Context index remain borrowed
from `values` and `value_strings`. Callers must keep both allocations alive and
immutable until downstream settings resolution and Context extraction finish.
The output contains no retained owner or external pointer.

The wrapper returns a 64-bit result: foreign ABI status in the high 32 bits and
the module result in the low 32 bits. It rejects oversized extents, nonempty null
ranges, wrapped addresses, and mutable aliasing before entering Core. Immutable
input ranges may overlap. Callers still own the validity of live allocations;
numeric range checks cannot establish the validity of arbitrary addresses.

## Publication contract

Success returns zero and writes exactly 128 bytes to `fields` and 16 bytes to
`metadata`. Any error preserves both output buffers, including their tails.
Both may be larger than their required prefix. Schema and Context size admission
run before output-capacity checks, so a malformed request still returns its
schema error with zero output capacity.

`fields` follows every offset, inactive-payload rule, reserved word, and tag in
the [Bedrock settings input ABI](bedrock_settings.md#input-descriptor). Its
version is 1. Request and Setting string spans refer to `value_strings`.
Extra-map fields select object nodes in `values`; omitted maps use `0xffffffff`
for the implicit empty map. An explicit empty object may retain its own index.
No map content is copied or merged during schema extraction.

`metadata` contains four little-endian `u32` words:

| Byte offset | Meaning |
|---:|---|
| 0 | ABI version, 1 |
| 4 | Selected Context root index in the same Value forest |
| 8 | Required CTX1 descriptor bytes from `pc_context_value_size` |
| 12 | Required Context string-pool bytes from `pc_context_value_size` |

The size calculation includes the complete borrowed input string pool and any
binary redacted bytes appended during Context extraction. The caller can pass
these sizes and the selected root to `pc_context_value_extract`. This module
does not publish a CTX1 descriptor itself.

## Original schema behavior

The implementation validates types before projecting them. In particular,
`top_k`, frequency and presence penalties, `seed`, filter settings, and turn
completion configuration must deserialize correctly even though a later
Bedrock policy may reject their use. The projection retains the six original
unsupported predicates in the existing mask; it does not carry their payloads.
`Value(false)` for the filter leaves its rejection bit clear.

The following distinctions are preserved by actual original-crate observations:

| Structure | Object behavior | Sequence behavior |
|---|---|---|
| CompletionRequest | Required model and Context; an omitted entire settings value uses original defaults; optional convenience fields may be omitted; omitted extra is empty | Between 3 and 7 elements, in original field order |
| LlmSettings | All 11 declared fields are required when settings is supplied | Exactly 11 elements |
| ServiceSettings | Both model Setting and extra map are required | Exactly 2 elements |
| UserTurnCompletionConfig | Optional strings may be omitted; marker strings and timeout Numbers are required | Exactly 8 elements, including optional positions |
| Setting | `state` is required; unit variants may omit `value`; an explicit unit payload must be Null | Exactly 2 elements |

Unknown object fields are ignored by the schema, while their underlying forest
representation must still be valid. Struct field order in sequences is the
order in the unchanged Rust declarations.

Setting variant names are `not_given`, `null`, and `value`. The map form also
accepts a tag such as `{"state":{"null":null}}`, as the real original enum
deserializer does. In the sequence form the tag must be a string. Numeric
variant identifiers fail in both positions. A `value` variant always validates
its concrete payload; the existence of `Default` implementations does not make
required fields in a supplied settings or configuration object optional.

Integer fields accept the original integer Number types and ranges: u32 for the
request maximum, u64 for maximum/top-k settings, and i64 for the seed setting.
Floating Numbers such as `1.0` cannot substitute for an integer field. Floating
fields admit finite f64, u64, or i64 Numbers. Integer conversion uses the native
binary64 operations, including rounding above 53 significant bits. Existing f64
bits, including negative zero and subnormals, remain exact. Non-finite Numbers
are outside the Value forest contract.

Context admission calls `pc_context_value_size`, which validates its complete
schema without calling Context semantic policy. Empty model identifiers, a zero
maximum, out-of-policy sampling values, unsupported settings, and semantically
invalid tool histories can therefore be schema successes. The later Context
validator and Bedrock settings owner apply their respective original policies.
Raw JSON parsing, decoded duplicate-key resolution, body preparation, and live
provider transport remain separate boundaries.

## Ownership, errors, and bounds

The function allocates a private 144-byte publication staging buffer and a
32-byte Context metadata buffer. Context sizing adds its own private workspace.
Every exit clears complete private owners before dropping them. No private
buffer escapes. Publication begins only after all schema checks, Context sizing,
profile limits, and output capacities succeed.

| Core result | Meaning |
|---|---|
| 0 | Complete schema admitted and both prefixes published |
| 0x80000e01 | Invalid Value forest |
| 0x80000e02 | Root outside the forest |
| 0x80000e03 | Original CompletionRequest or nested schema rejection |
| 0x80000e04 | Output below 128 or 16 bytes after schema admission |
| 0x80000e05 | Private allocation failure |
| 0x80000e06 | Context extraction exceeds the bounded profile |

Nested Context allocation/profile errors are translated into this module's
range. A Context descriptor/string-pool size above 1 MiB is rejected without
truncation. The three measured allocation requests at the largest exercised
path have at most three live owners.

## Evidence and reproduction

The retained primary fixture contains 3,082 inputs, including 398 schema
successes. Its original Rust 1.99.1 shared library compiles the complete
unchanged `pipecat-core` and `pipecat-services` crates under the original
dependency identities. It calls `serde_json::from_value::<CompletionRequest>`
directly, recording typed request/Context witnesses. Compilation is test-only.
The fixture binds every source, bridge, builder, dependency, binary, input,
observation, and execution count.

That evidence was produced by GitHub Actions run `49457369785` at commit
`1555c5505a75457d7ed87d4f286adeb4bd2542b3`, tree
`6a554569bf8b332a8bde9894d916513c9910b9d7`. The source-bound envelope and all
artifact hashes were verified before the fixture was admitted locally.

The additional directed fixture is generated by this module's test recorder
against the same real source-bound library. It retains 1,161 further inputs,
419 schema successes, and 1,580 original conversion calls. These cases cover
adjacent-tag map/sequence differences, external tag payloads, omitted
configuration options, integer-to-f64 boundaries and seeded integer conversions,
negative zero, subnormals, and schema successes with later policy failures.
Its recorder hash is mandatory; changing the recorder requires fresh original
execution to regenerate this fixture.

```sh
python3 -B hia/services/generate_completion_request_value.py --check
PIPECAT_HEPTA_ROOT=/absolute/Hepta-pinned \
python3 -B -m unittest discover -s hia/tests \
  -p test_completion_request_value_native.py -v
```

For fresh comparisons, set `PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE` to the
verified original `libcompletion_request_value_original.so`, alongside its
build receipt. This remains an optional test input, not a production dependency.
The directed recorder is explicit:

```sh
PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE=/absolute/libcompletion_request_value_original.so \
python3 -B hia/tests/test_completion_request_value_native.py \
  --record-directed hia/tests/data/completion_request_value_directed.json.gz
```

All nine tests passed with fresh original execution in 8.821 seconds: 3,082
primary observations, 1,161 additional observations, 5,060 fresh original
conversion calls, and 5,381 counted native calls. Every successful request
projection and extracted Context witness matched. Separate controls cover every
short output size, malformed forests, selected subtrees, unaligned ranges,
foreign guards, nested profile limits, input preservation, and mutation of
retained evidence. Eighteen allocator paths and all 36 injected allocation
failures preserved public outputs and inputs, with zero live owners or dirty
frees.
All nine tests also passed in retained-evidence mode in 5.321 seconds with the
original-oracle environment variable removed; that run made zero Rust calls.

The actual assembled closure has 69 functions, 12,809 lines and 506,412 bytes.
The shared library is 521,192 bytes. These measurements remain within the
unchanged pinned toolchain limits. Build receipt execution flags describe the
build operation; the test results above provide separate actual execution
evidence.

| Artifact | SHA-256 |
|---|---|
| Generated HIA | `5b81325a5112b071cfc4558f242398d011978b416a7e8e323291a1b29550b2cc` |
| ABI | `4d59f031afd409cba4dee2cbdd9c7ee75fc526050265831bc81c4c261be1d65a` |
| Assembled closure | `250eecf956c6ea313cfbf4a5916ddb924cffda83899bab8440ff8d79259d90be` |
| Native shared library | `bd0df9e825cb272d8d306313856961d1b697b432982a821ac3850e42e8a49a56` |
| Primary original fixture | `98008f9bc6c8c0f2c42b2576429f750ed2bfea57cb90c52445995c6b5dc13375` |
| Directed original fixture | `c26ead8bc331327593b9ebfaa13b1fbdea725a2710226f8d5f152fa117e5a90c` |

These finite observations qualify the request schema boundary. They do not
establish completion of the Bedrock crate, body adaptation, or provider sessions.
