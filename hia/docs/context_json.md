# Native raw JSON to Context validation

## Qualified boundary

`services/context_json` completes the synchronous path from raw JSON bytes to
Context schema conversion and ordered Context semantic validation. It composes
the existing HIA `protocol/json_forest` and `services/context_value` modules.
There are no host parser, schema converter, validator or runtime callbacks.

The semantic sequence is the original
`serde_json::from_slice::<Value>` followed by
`serde_json::from_value::<Context>` and `Context::validate`. Parsing into a
Value first is observable: duplicate object fields retain their last decoded
key occurrence before Context deserialization begins. Earlier duplicate values
still undergo JSON admission, including string, number and nesting checks.

All eight tests passed in fresh mode in 24.231 seconds. The same eight tests
passed in retained-only mode in 16.629 seconds with both original-library
environment variables removed. They cover 5,998 retained
raw inputs and invoke two separately built, source-bound original Rust libraries
for every input. The complete emitted closure contains 111 functions, below the
compiler's 128-function limit. Its assembled source is 623,837 bytes and 15,402
lines, also within the fixed 1 MiB and 16,384-line composition limits.

This is a validation entrypoint. Provider request emission, transport, sessions,
long-lived Context ownership and full crate retirement remain separate
integration work.

## Interface

```text
pc_context_json_validate(source: readbuf) -> u32
```

Success is zero. The physical Linux x86-64 borrowed ABI takes a pointer and
unsigned 64-bit byte length and returns a `u64`: high32 is the foreign-range
status, and low32 is the HIA result. The sole input extent is at most 1 MiB.
The caller keeps the input live and unchanged throughout the synchronous call.
Unaligned valid ranges are accepted. The function never changes input bytes.

High32 statuses 1, 2 and 3 reject excessive extents, nonempty null ranges and
address wrap respectively, before entering HIA or allocating memory. A null
pointer with zero length reaches ordinary JSON admission and is rejected as an
empty document. There is no mutable caller buffer or output-publication stage.

## Results and precedence

| Low32 result | Meaning |
| --- | --- |
| `0` | JSON, Context schema and Context semantics all accepted |
| `0x80000001` | JSON syntax, string or UTF-8 admission failure |
| `0x80000003` | Original default JSON nesting profile exceeded |
| `0x80000004` | JSON number outside the original finite-number profile |
| `0x80000b02` | JSON forest temporary allocation failed |
| `0x80000b03` | JSON forest token, node or string profile exceeded |
| `0x80000c03` | Original Value-to-Context schema conversion failed |
| `0x80000c05` | Context Value temporary allocation failed |
| `0x80000c06` | Context Value descriptor/string profile exceeded |
| `0x80000b10`–`0x80000b20` | Ordered Context semantic policy errors |
| `0x80000d01` | This composition's metadata, node or string allocation failed |

Dependency results are forwarded unchanged. The Context policy codes retain the
mapping documented in [context.md](context.md). Internal forest/index/descriptor
admission errors would also be forwarded; they are not expected from the exact
private buffers produced by an unchanged, successfully parsed source.

The order inside HIA is metadata allocation, complete forest sizing/admission,
exact forest owner allocation, parsing, Context schema extraction and Context
semantic validation. An injected first allocation failure therefore precedes
JSON admission. With functioning allocation, JSON failures precede all Context
schema and semantic failures. Context schema conversion must complete before a
semantic rule is evaluated.

For example, `{"messages":null,"messages":[]}` succeeds because the parsed
Value retains the final empty array. Reversing those values produces the schema
error. Escaped keys such as `"\u006dessages"` participate in the same decoded-key
duplicate resolution. An earlier `1e9999` or unpaired surrogate remains a JSON
error even if a later duplicate would otherwise create a valid Context.

The source-size, forest-size and Context-size profiles are distinct. Typed
forests can share strings that would need repeated copies in raw JSON. Six
retained typed Context cases serialize beyond the raw input profile; they are
excluded from the raw oracle corpus, and excessive source extents are tested
independently at the foreign ABI boundary.

## Ownership

The new entrypoint owns a 16-byte forest metadata buffer and two buffers sized
to the exact node/string byte counts reported by `pc_json_forest_size`. It then
calls `pc_json_forest_parse` into those private owners and passes read-only views
of the resulting root to `pc_context_value_validate`.

The Context Value dependency owns its metadata and extracted Context buffers;
the forest dependency owns its parsing/sorting workspace. Each dependency
retains its existing complete cleanup contract. The outer entrypoint ends all
loans and clears every byte of all three owned buffers before dropping them on
every returning path, including partial allocation success and downstream
schema or semantic refusal. A zero-length string pool is a valid empty owner.

The interposer exercised 15 success/refusal/foreign-range paths and injected
failure at all 144 observed allocation positions. It found zero outstanding
owners, zero nonzero bytes at release and no modified input. The maximum was
18 allocation requests during one admitted call and eight simultaneously live
owners. Foreign-range refusals made no allocation requests. Test-only C supplies
the interposer; the production closure remains direct HIA machine code.

## Original composition evidence

The expected results are recorded by chaining two original libraries. The JSON
library calls the unchanged locked serde parser and exports its exact typed
forest. The Context Value library reconstructs those Value variants, invokes
the unchanged original Context deserializer and validator, and returns the
semantic result. No native HIA intermediate or Python validation result is used
as an oracle.

The raw corpus combines the existing JSON parser cases, JSON encodings of the
in-profile Context Value cases, and additional duplicate-field and exact-limit
controls. Python encoding only creates inputs; both their parsed interpretation
and expected result come from the original libraries.

| Input family | Cases | Parser refusal | Schema refusal | Semantic refusal | Accepted |
| --- | ---: | ---: | ---: | ---: | ---: |
| Existing JSON corpus | 1,751 | 453 | 962 | 0 | 336 |
| Encoded Context Value corpus | 4,219 | 53 | 1,052 | 2,308 | 806 |
| Directed composition controls | 28 | 5 | 4 | 1 | 18 |
| Total | 5,998 | 511 | 2,018 | 2,309 | 1,160 |

Recording made 11,485 original parser calls, 8,956 original Value-to-Context
conversion calls and 6,938 original Context validation calls. Fresh native
qualification repeated that entire original sequence. Multiple-error mutation
inputs retain the parser's existing admission-class comparison policy. All
other retained statuses are compared exactly.

The test report records 6,026 ordinary native observations, with further direct
foreign-range, unaligned-input and allocator calls. Additional controls cover
the full 1 MiB source extent, excessive extents, default nesting limits, node
profile refusal, exact input preservation, generation, source-bound compilation
and rejection of altered retained outcomes or execution counts. There are no
skips when fixtures or required native tools are missing.

`test_context_json_native.py --record-original` writes the new retained fixture
only after calling both real libraries for every raw input. Its receipt binds
the complete recorder source, both original build receipts, the raw input
digest, all per-case source hashes, all outcomes and exact original call counts.
Changing the recorder requires a new original recording. Ordinary tests need
the retained fixture but do not require Rust or either original shared library.

The original JSON library comes from
[run 49452908422](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49452908422),
at commit `fe71be5ee58696eccc69cfc6c73b75417dfce103`. The Context Value library
comes from
[run 49453436372](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49453436372),
at commit `3fb67dc746b3f78bc74f7dd4fdd197be87553a0c`. Both use Rust 1.99.1 and
the original locked sources. Their downloaded ZIPs, commit/tree envelopes,
source inventories and every artifact file were verified before local loading.

## Reproduction and native identities

Compiler pin: `dafd797f12c3175241d5977166a243db51b2cea7`.
Target: existing Linux x86-64 borrowed-byte direct native profile.

```sh
python3 -B hia/services/generate_context_json.py --check
python3 -B hia/tools/build.py --hepta "$PIPECAT_HEPTA_ROOT" \
  --module services/context_json --kind shared \
  --output /path/to/new-context-json-build --jobs 1
PIPECAT_HIA_BUILD_DIR=/path/to/new-context-json-build \
  python3 -B -m unittest discover -s hia/tests \
  -p test_context_json_native.py -v
```

For fresh comparison, set both `PIPECAT_JSON_FOREST_ORACLE` and
`PIPECAT_CONTEXT_VALUE_ORACLE` to their verified `.so` paths. Providing just one
is an explicit error. With both set, the same test suite repeats the original
pipeline for every input. To regenerate retained evidence, run the test file
with `--record-original hia/tests/data/context_json_original.json.gz` and both
variables set.

| Item | SHA256 |
| --- | --- |
| HIA source | `97d5eb28bae39aba3096aa6eec66e7219dc7ad68d57255f8adb2ada4ae012553` |
| ABI | `71bedad6016622556552dfa7e4b6f560d857674c383311ada214dda9c9c74a94` |
| Assembled source | `ac7f23ea119ff28bc60e238d218740bd12c9857c3b00abd0c28e65ed9193afd2` |
| Native shared object | `f8cdc15c5cb8ca01e1473b71335ae697cd61f6fbd6b12ca5f8e0b132afbafa26` |
| Retained original fixture | `a83a7040482da6c87a86d46763145e48aea0d600c3f0d369599faff54e07c90e` |
| Original observation transcript | `1aa1828f240425ebbc4fe9906b17b687ab07b261dd3104d49de90572a984fc83` |

The native shared object is 744,560 bytes. Its only dynamic imports are `abort`,
`calloc`, `free`, `memset`, `memcpy` and `memmove`. Neither original Rust oracle
is a production dependency.
