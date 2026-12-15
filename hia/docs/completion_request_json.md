# Native CompletionRequest admission from JSON

`services/completion_request_json` composes the native
[JSON Value parser](json_forest.md) with the full
[CompletionRequest schema](completion_request_value.md). Success publishes a
caller-owned Value forest, its string pool, the existing 128-byte settings
input, and a 32-byte size/index record. Every reference in the published
request points into those caller-owned copies.

The production path is HIA Core v8 compiled directly to Linux x86-64 machine
code. Parsing, Number conversion, schema admission, copying, and owner cleanup
run in HIA. Python generates and qualifies source; the separate original Rust
libraries provide test evidence. Neither is a production callback.

## Entry points and storage

```text
pc_completion_request_json_size(
    source: readbuf, metadata: mutbuf
) -> u32

pc_completion_request_json_extract(
    source: readbuf, values: mutbuf, value_strings: mutbuf,
    fields: mutbuf, metadata: mutbuf
) -> u32
```

Both functions return zero on success. `size` performs complete JSON parsing
and Request schema admission, then writes exactly 32 bytes of metadata. It
does not retain parsed storage. `extract` repeats admission and publishes all
four outputs together. Keep the source unchanged between calls when using the
measured capacities.

Every borrowed extent is at most 1 MiB. Output buffers can be larger than their
required prefixes, within that limit; all unused bytes remain unchanged.
Callers supply separate, nonoverlapping mutable ranges. Source bytes remain
unchanged. Unaligned ranges are supported.

The successful `values` prefix is a complete canonical forest of 48-byte nodes,
rooted at index zero. `value_strings` contains its exact associated pool. The
forest follows [the shared Value ABI](value_forest.md). `fields` follows every
offset, tag, inactive-payload rule, and reserved word in the
[Bedrock settings input descriptor](bedrock_settings.md#input-descriptor).
The module does not merge the request and settings extra maps.

String spans in `fields` refer to `value_strings`; extra-map node indices and
the Context root refer to `values`. A missing extra map retains the existing
`0xffffffff` implicit-empty-map sentinel. None of these are machine pointers.
After extraction, the source JSON and all private parsing owners are no longer
needed. Keep the published forest and pool alive and immutable until downstream
Context extraction, settings resolution, and body preparation finish.

## Metadata

Both entry points publish these eight little-endian `u32` words:

| Byte offset | Meaning |
|---:|---|
| 0 | Metadata version, 1 |
| 4 | Number of Value nodes |
| 8 | Value bytes, exactly node count × 48 |
| 12 | Value string-pool bytes |
| 16 | Selected Context root in the published forest |
| 20 | Required CTX1 descriptor bytes |
| 24 | Required Context string-pool bytes |
| 28 | Request fields bytes, exactly 128 |

The Context sizes come from `pc_context_value_size`, including binary redacted
bytes appended to the Context pool during later extraction. Callers can pass
the published forest, pool, root, and capacities directly to
`pc_context_value_extract`, and pass the fields plus the same forest/pool to
`pc_bedrock_settings_resolve`.

## Original semantics and error order

The semantic sequence is `serde_json::from_slice::<Value>` followed by
`serde_json::from_value::<CompletionRequest>`. Duplicate object keys therefore
use the parser's last-value behavior before the Request schema runs. This
also applies to escaped spellings of a key and nested Context/Setting objects.
An invalid JSON value, such as an overflowing Number or unpaired surrogate,
still fails even if a later duplicate would have replaced it.

All Request fields, nested settings, concrete `Setting<T>` payloads, Context
schema fields, and turn-completion configuration are admitted before
projection. Unknown object fields remain subject to JSON admission. Integer
versus floating Number distinctions and binary64 bit patterns are preserved.
For example, a raw `-0` temperature retains negative-zero bits, while a raw
`-0` cannot supply an integer maximum-token field.

This boundary performs schema and size admission. It does not run Context
semantic policy or Bedrock provider policy. A schema-valid tool message without
its semantic prerequisites, empty model, or out-of-policy temperature may
therefore be published for a subsequent policy stage to reject.

Foreign ABI checks run before entering Core. With allocations available, JSON
admission precedes Request schema admission, and both precede output-capacity
checks. Supplying empty output buffers cannot mask a JSON or schema error.
Allocation failure reports the stage whose allocation failed.

| Low 32-bit result | Meaning |
|---|---|
| `0` | Published successfully |
| `0x80000001` | Forwarded JSON syntax, Unicode, or UTF-8 admission error |
| `0x80000003` | Forwarded JSON depth limit |
| `0x80000004` | Forwarded JSON Number range error |
| `0x80000b01`–`0x80000b03` | Unchanged JSON forest capacity/allocation/profile results |
| `0x80000e01`–`0x80000e06` | Unchanged CompletionRequest Value results, including `e03` schema and `e05` allocation |
| `0x80001101` | This composition's private-owner allocation failure |
| `0x80001102` | A caller output is too short after admission |

Internal dependency capacities are measured or fixed to their exact ABI sizes;
ordinary caller-capacity failures use `0x80001102`. The inherited parser profile
limits lexical tokens to 32,768 and stored nodes to 21,845, with each published
pool and buffer extent at most 1 MiB.

The foreign wrapper returns a 64-bit value: Core status in the low half and ABI
status in the high half. ABI codes 1, 2, 3, and 4 respectively reject oversized
extents, nonempty null pointers, wrapped ranges, and mutable aliasing. Numeric
range checks still require the caller to supply live allocations.

## Transaction and erasure

A shared driver owns parser metadata, exact-sized private nodes and strings,
128 bytes of projected fields, and Request metadata. Dependencies allocate
their own temporary owners. The driver completes parsing, schema admission,
and all four output-capacity checks before its first public write. It then
copies the already validated nodes, pool, and fields and publishes metadata.
No fallible dependency call follows the first public store.

Every normal success or failure clears and drops all private owners. On any
error, all caller output bytes remain exactly as supplied. The size entry uses
empty private views for its unused output positions; those zero-length owners
issue no allocator request. The qualification harness observes at most 18
allocation requests and 10 simultaneously live nonempty owners.

## Exact static function composition

Adding every function from both dependency modules would exceed the build
tool's existing 16,384-line assembly limit. The generator therefore computes
the exact static call closure of these two exports. It selects whole original
function blocks without changing any byte within a block. The wrapper's three
new functions share one driver and use the existing `_vf_load` helper.

The resulting program contains **91 functions, 16,374 lines, and 663,675
bytes**. The complete source inventory contains 123 functions. No compiler,
assembly, or function limit was changed. The actual qualification build uses
the pinned hosted compiler. Its 91-function closure is also below the cold
path's 128-function bound; this comparison does not claim a separate cold
compiler replay. The hosted path's larger function allowance is not needed.

[`completion_request_json.inputs.json`](../services/completion_request_json.inputs.json)
records all original HIA and ABI hashes, every original module's complete
function-name list, the full function inventory with source-block hashes and
static callees, the exact selected function set, and the assembled identity.
Unused original functions remain bound by this inventory. The generated ABI
has no additional source dependencies because the selected function bodies
are already present in the generated program.

`generate_completion_request_json.py --check` recomputes the whole inventory
and reachable closure. It rejects duplicate definitions, unresolved calls
even in unselected functions, ambiguous call metadata, unsupported call forms,
and source text that was not completely parsed. Recursive original JSON
functions remain represented by their existing static call edges. Mutation
controls cover missing targets, duplicate metadata keys, indirect calls,
stray text, duplicate definitions, and unreachable functions with missing
targets. A separate test changes an unused original function and confirms that
the checked-in manifest no longer passes the generation gate.

Run the generation check before accepting a build. The ordinary native receipt
binds the final assembled program and ABI; the composition manifest and its
test additionally bind those bytes to their complete upstream source set.

## Real original evidence and qualification

The retained fixture is
[`completion_request_json_original.json.gz`](../tests/data/completion_request_json_original.json.gz).
Its recorder is the complete
[`test_completion_request_json_native.py`](../tests/test_completion_request_json_native.py)
file. Recording loads both existing source-bound original shared libraries:

1. [`build_json_forest_oracle.py`](../tests/build_json_forest_oracle.py) executes
   the locked original `serde_json` parser and publishes the actual canonical
   Value forest and pool.
2. [`build_completion_request_value_oracle.py`](../tests/build_completion_request_value_oracle.py)
   passes that forest to the unchanged original `CompletionRequest`
   deserializer and returns its exact typed witness.

The recorder supplies no replacement parser or Request schema algorithm. It
retains the successful original nodes, pool, parser metadata, and complete
typed request witness, including floating-point bits. It binds the entire
recorder, imported corpus/support files, both complete original build receipts,
all labeled input bytes, output observations, and actual invocation counts.
The frozen original bridges, builders, and corpora remain unchanged. Re-recording
requires both authenticated libraries; a changed source hash alone cannot
substitute for executing them.

The actual retained corpus contains:

| Source | Inputs |
|---|---:|
| Original JSON forest corpus | 1,751 |
| Original Request Value corpus serialized as raw JSON | 3,082 |
| Additional original Request schema/Number cases | 1,161 |
| Directed raw JSON, duplicate-key, numeric, and profile cases | 45 |
| **Total** | **6,039** |

Original execution parsed **5,578** Values and admitted **848** Request schemas.
The other results are 461 parser/profile failures and 4,730 schema failures.
Recording and a full fresh comparison each execute **11,617 original parser
calls** and **6,426 original Request conversions**. A successful original
conversion has separate witness sizing and publication calls.

All **9 tests** pass in fresh and retained modes. A complete native run performs
**14,634 calls**, including downstream Request/Context views and settings
policy checks. It compares the exact published forest, pool, and complete
typed witness; verifies every metadata word and all unused output tails; and
overwrites the original JSON before consuming published storage. Four valid
inputs are exactly 1 MiB: whitespace, model, an ignored string, and message
content. Depth, Number overflow, malformed UTF-8, forest-capacity, all short
output positions, empty outputs, and byte-unaligned ranges are covered.

The allocator harness runs **52 paths** and injects failure at each observed
allocation request, totaling **604 failure cases**. All outputs remain unchanged
on failure. Every tracked allocation is freed after clearing; live-owner and
dirty-free counts are both zero. An additional **32 foreign ABI cases** make
zero allocation requests. The shared object's undefined symbols are exactly
`abort`, `calloc`, `free`, `memset`, `memcpy`, and `memmove`; no host parser,
schema dispatcher, provider bridge, or fallback is present.

The evidence identities are:

| Item | SHA-256 |
|---|---|
| Generated/assembled HIA | `72f4bd022e91bf8c37de389b00e9cfc199da21bdde2fb59b4cdac73f45fdb095` |
| ABI | `48b8bf21c9351413b82e6da6c702bd39f3b205cd4dd0942c023fbfed52c28090` |
| Full source-composition manifest | `140864c827d4862e406a437fc2bba736ac58de9e814bf0c5fcdd7c01dfc0cd10` |
| Recorder/test source | `83dfa4a3e72df0d411c35fb9dbedf7bfeac84a14d5598811be02263f3935b3d9` |
| Original retained fixture | `3fa1e1fac74b19d6edfebd0bb60518d6bda01cbb91075e7c1fbe3acd111e55a8` |
| Original observations | `777c690c4e157ef35b0faff03e49a7e3bc8ed43743f181e8a350c9ef7bd73095` |

## Reproduce

Use the Hepta checkout authenticated by `hia/toolchain.lock.json`, and a new
build output directory:

```sh
python3 -B hia/services/generate_completion_request_json.py --check
python3 -B hia/tools/build.py \
  --hepta /absolute/path/to/pinned-hepta \
  --module services/completion_request_json \
  --module services/completion_request_value \
  --module services/context_value \
  --module services/bedrock_settings \
  --kind shared --jobs 1 --output /absolute/path/to/new-native

PIPECAT_HIA_BUILD_DIR=/absolute/path/to/new-native \
  python3 -B hia/tests/test_completion_request_json_native.py -v
```

For a fresh comparison, additionally set both `PIPECAT_JSON_FOREST_ORACLE`
and `PIPECAT_COMPLETION_REQUEST_VALUE_ORACLE` to their real `.so` artifacts.
Each must have its authenticated original build receipt alongside it. Supplying
only one library is an error. To regenerate the retained fixture, set those
same variables and run:

```sh
python3 -B hia/tests/test_completion_request_json_native.py \
  --record-original hia/tests/data/completion_request_json_original.json.gz
```

This module closes the raw JSON-to-Request storage boundary. Provider policy,
body construction, authentication, transport, and response handling remain
separate stages of the complete service path.
