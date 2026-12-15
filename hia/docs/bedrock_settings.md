# Native Bedrock settings resolution

`services/bedrock_settings` implements the original
[`BedrockSettings::resolve` and `inject_trailing_user`](../../rust/crates/pipecat-aws-bedrock/src/settings.rs)
over an explicit typed, borrowed request view. It resolves model and system
overrides, maximum tokens and sampling values, rejects unsupported settings,
overlays both extra maps in decoded-key order, validates every supported extra,
and publishes a complete resolved settings descriptor.

The HIA instructions execute directly as Linux x86-64 machine code without
allocation or calls into Rust or Python. Python drives source generation,
compilation and tests. Complete request admission, Context validation, body
construction, transport ownership and live provider acceptance remain separate.

## Entry and lifetime

```text
pc_bedrock_settings_resolve(fields: readbuf, nodes: readbuf,
                           strings: readbuf, output: mutbuf) -> u32
```

Every extent is at most 1 MiB. `fields` is exactly 128 bytes; `nodes` and `strings`
use the [Value forest ABI](value_forest.md). Both extra maps select nodes in that
forest. Request model/system strings also reference `strings`. The function
validates the entire forest, referenced UTF-8 spans, descriptor tags and reserved
fields before applying the original policy. An empty forest is allowed when both
extra maps use the empty-map sentinel.

Output offsets and indices remain meaningful only while the original input
buffers stay alive and immutable. This is a borrowed view, without retained
ownership or authentication against later mutation. No external pointers or Rust
allocation layout are stored.

The foreign wrapper returns ABI status in the high 32 bits and the module result
in the low 32 bits. It rejects oversized extents, nonempty nulls, address wrap and
mutable overlap. Immutable ranges may alias. Callers must supply live allocations;
numeric checks do not prove the validity of arbitrary pointers.

## Input descriptor

All integers are little-endian and may be unaligned. Setting tags are 0 for
`NotGiven`, 1 for `Null`, and 2 for `Value`. Option-presence flags are 0 or 1.
Inactive payload fields must be zero, including both words of unused string spans.

| Offset | Width | Meaning |
|---:|---:|---|
| 0 | 4 | ABI version, 1 |
| 4 | 4 | Model Setting tag |
| 8, 12 | 4 each | Request model offset and byte length |
| 16, 20 | 4 each | Setting model offset and byte length |
| 24 | 4 | Request system instruction present |
| 28, 32 | 4 each | Request system instruction offset and byte length |
| 36 | 4 | System instruction Setting tag |
| 40, 44 | 4 each | Setting system instruction offset and byte length |
| 48 | 4 | Request maximum tokens present |
| 52 | 4 | Maximum tokens Setting tag |
| 56 | 4 | Request maximum tokens, original u32 |
| 60 | 4 | Reserved, zero |
| 64 | 8 | Setting maximum tokens, original u64 |
| 72 | 4 | Request temperature present |
| 76 | 4 | Temperature Setting tag |
| 80 | 8 | Request temperature, exact binary64 bits |
| 88 | 8 | Setting temperature, exact binary64 bits |
| 96 | 4 | Top-p Setting tag |
| 100 | 4 | Reserved, zero |
| 104 | 8 | Setting top-p, exact binary64 bits |
| 112 | 4 | Request extra object index, or 0xffffffff for an empty map |
| 116 | 4 | Settings extra object index, or 0xffffffff for an empty map |
| 120 | 4 | Unsupported-setting predicate mask |
| 124 | 4 | Reserved, zero |

The mask at 120 projects six original rejection predicates: bits 0–3 indicate
`Value` for top-k, frequency penalty, presence penalty and seed; bit 4 indicates
`filter_incomplete_user_turns == Value(true)`; bit 5 indicates
`user_turn_completion_config == Value(_)`. Other bits are invalid. Those rejected
payloads cannot enter a successful result and are not carried by this ABI. Their
original types must already have been admitted by the upstream typed request
owner. `Value(false)` for the filter remains allowed, as in Rust.

Extras select object nodes or the empty-map sentinel. An object may be a subtree
in a larger validated forest. Duplicate and unsorted forest keys are rejected;
raw-JSON decoded-key last-wins conversion is a preceding operation.

## Successful output

Success returns 0 and writes exactly the first 64 output bytes. Every failure
preserves the complete output buffer. No temporary allocation is needed.

| Offset | Width | Meaning |
|---:|---:|---|
| 0 | 4 | ABI version, 1 |
| 4 | 4 | Presence and policy flags |
| 8, 12 | 4 each | Resolved model span |
| 16, 20 | 4 each | Resolved system instruction span, zero if absent |
| 24 | 8 | Resolved maximum tokens, zero if absent |
| 32 | 8 | Resolved temperature bits, zero if absent |
| 40 | 8 | Resolved top-p bits, zero if absent |
| 48 | 4 | Nonempty stop-sequences array index, or 0xffffffff |
| 52 | 4 | Additional-model-fields object index, or 0xffffffff for the implicit default {} |
| 56 | 4 | Latency: 0 absent, 1 standard, 2 optimized |
| 60 | 4 | Effort: 0 absent, 1 low, 2 medium, 3 high, 4 xhigh, 5 max |

Flags are system-present (bit 0), maximum-tokens-present (1), temperature-present
(2), top-p-present (3), prompt-caching (4), inject-trailing-user (5), and nonempty
stop-sequences (6). A present empty system string retains its presence bit.
Floating negative zero retains its exact bits. An empty stop-sequences array is
omitted, matching the original inference map.

## Ordering and limits

After typed admission, policy follows the original order: null model, model
syntax, maximum tokens, sampling, unsupported typed settings, then merged extras
in decoded UTF-8 key order. Settings extras replace request extras even when the
replacement is Null. Null extras are then skipped, including unknown keys.
Invalid values replaced by another entry are never evaluated.

All policy checks precede output-capacity admission. An invalid request therefore
returns its original error even when output capacity is zero. Original model
character rules, the 2,048-byte model limit, 8,192 stop-sequence count, 1,024-byte
individual stop limit and Claude substring exclusions are retained. Larger
original request representations remain outside this borrowed profile and may
not be silently truncated.

| Result | Meaning / original error text |
|---|---|
| 0x80000b01 | Invalid descriptor or selected extra-map shape |
| 0x80000b02 | Invalid Value forest |
| 0x80000b03 | Output shorter than 64 bytes |
| 0x80000b10 | Bedrock model cannot be null |
| 0x80000b11 | invalid Bedrock model identifier |
| 0x80000b12 | invalid Bedrock max_tokens |
| 0x80000b13 | Bedrock sampling values must be between zero and one |
| 0x80000b14 | Bedrock setting requires a model-specific field or turn gate |
| 0x80000b15 | stop_sequences must be an array |
| 0x80000b16 | invalid stop_sequences |
| 0x80000b17 | invalid Bedrock latency |
| 0x80000b18 | invalid Bedrock effort |
| 0x80000b19 | prompt caching must be boolean |
| 0x80000b1a | additional model fields must be an object |
| 0x80000b1b | unknown Bedrock setting |

The original Unsupported category applies to 0x80000b14 and 0x80000b1b; the other
original policy errors are InvalidRequest. Native descriptor, forest and capacity
errors are separate outcomes.

## Reproduction

```sh
python3 -B hia/services/generate_bedrock_settings.py --check
PIPECAT_HEPTA_ROOT=/absolute/Hepta-pinned \
python3 -B -m unittest discover -s hia/tests \
  -p test_bedrock_settings_native.py -v
```

The mandatory retained fixture comes from compiling four complete unchanged
original crates under the original dependency lock. It binds source, bridge,
builder, dependency, executable and input/output hashes. The Rust bridge calls
the actual public resolve and inject-trailing-user methods. Bit-input overrides
permit original Rust observations for NaNs, infinities and signed zero. Adapter
errors remain distinct and cannot count as original policy results.

The corpus covers sparse overrides, all extra schemas, null replacement, merged
error ordering, Unicode strings, unsupported settings and sampling bits. Separate
native controls cover every binary64 exponent with both signs and mantissa
boundaries, exact stop limits, full-size system pools, every short output,
unaligned rows, alias guards and error atomicity. Optional
`PIPECAT_BEDROCK_SETTINGS_ORACLE` selects a fresh source-bound oracle build
directory for live replay. Request extraction, body conversion and provider
sessions require their own integration evidence.

Nine tests passed, including eight native execution tests and a retained-output
binding test. All 3,294 freshly executed original-crate observations
match: 996 successful resolutions and 2,298 original errors, with no adapter
errors. The independent floating controls execute 13,312 exponent/sign/mantissa
and seeded cases. These finite observations qualify this boundary; they do not
establish whole-crate replacement or an end-to-end provider session.
The fixture retains the exact original output transcript, verifies its execution
digest, and checks that the parsed result list agrees with those bytes. Mutation
controls reject a changed transcript, result entry or expected output digest.
