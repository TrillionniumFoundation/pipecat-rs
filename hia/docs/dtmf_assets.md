# Native loading of the original DTMF resources

`audio/dtmf_assets.hia` implements the bounded resource-loading composition
from `rust/crates/pipecat-audio/src/dtmf.rs::load_dtmf_audio`. It selects the
original WAV for a keypad entry, parses its RIFF/WAVE structure, validates the
fixed resource pack with native SHA-256 and performs the original sinc
resampling algorithm through native HIA.

The host supplies the complete immutable resource pack as a read-only buffer.
It does not select a WAV, parse PCM, generate samples, resample audio or supply a
trusted digest. Resource byte I/O and playback are still host/integration
boundaries; this module does not open a filesystem or an audio device.

## Exact original resources

`audio/assets/dtmf.pack` concatenates all twelve original WAV files without
headers, padding or transformation, in `KeypadEntry::ALL` order:

`1, 2, 3, 4, 5, 6, 7, 8, 9, 0, #, *`.

Each WAV has 8078 bytes, including its original LIST metadata and 8000 PCM
bytes. The pack therefore has exactly **96936 bytes**. Its fixed SHA-256 is:

`9a0f6c542afb0f382de4e725b958c51e069066bd9fde8a0671f326ff07c7d0d1`.

`audio/dtmf_assets.manifest.json` records each ordinal, character, original
repository path, offset, length and source SHA-256, plus the complete pack
length and digest. `audio/generate_dtmf_assets.py` checks a pinned length and
digest for each original WAV before packaging. It copies data only; it does
not decode or create PCM. The check mode verifies both committed outputs
without rewriting them:

```sh
python3 -B hia/audio/generate_dtmf_assets.py --check
```

Changing an original asset requires an explicit reviewed update of the pins,
pack, manifest, native expected digest and original controls. Ordinary test
execution never regenerates those resources.

## Native validation and composition

The HIA module depends on `audio/wav`, `audio/sinc` and `crypto/sha256`.
The selected WAV parser is the existing complete native PCM16 parser adapted
to a bounded range within the pack. Logical offsets remain relative to that
WAV, while loads translate them to absolute pack offsets. All chunk bounds are
checked against the selected WAV extent. The parser visits trailing chunks,
handles the original LIST chunk, and validates PCM format, frame alignment,
rate and byte-rate consistency.

After parsing, the resource profile requires 8000 Hz, mono PCM16 with 8000 PCM
bytes. The native code computes required output and state sizes, checks all
capacities, then hashes **the complete pack** against its compiled constant.
A changed sample, WAV header, metadata byte or unselected resource is rejected.
No caller-provided checksum is accepted as evidence.

SHA work uses the first 96 bytes of the caller's work buffer. Before hashing,
the module saves those bytes in twelve scalar u64 values; it restores them
unconditionally after comparing the digest. Therefore a failed integrity check
leaves state, output, metadata and work unchanged. Verification, metadata and
raw-WAV operations also preserve work on success.

Every resource operation verifies the pack anew. There is no cached
"verified" flag that can be reused with a different allocation. The caller
must keep the entire pack immutable during each synchronous call, as for every
borrowed read buffer. The HIA module retains no source pointer afterward.

For an 8000 Hz request, loading copies the original PCM bytes exactly.
For another admitted rate, native code initializes the existing mono sinc
state, feeds the selected PCM frames, emits available output, flushes the
finite tail and resets the runtime counters. It uses the original cutoff,
window, normalization, phase progression, edge repetition and PCM rounding
implemented by `audio/sinc`. No host resampler is called.

## Rates, lengths and state

The original 8000 Hz source and original 1/64 through 64 resampling-ratio
constraint admit every integer output rate from **125 through 512000 Hz**.
Rate zero is a rate error; positive rates outside that interval are ratio
errors. Nyquist checks from explicit DTMF *synthesis* do not apply to loading
and resampling the recorded resources.

The source has 4000 mono frames. The original final-frame rule rounds exact
halves upward, so output has

`floor((output_rate + 1) / 2)` frames,

or twice that many bytes. For example, 125 Hz produces 63 frames / 126 bytes,
11025 Hz produces 5513 frames / 11026 bytes, and 512000 Hz produces 256000
frames / 512000 bytes.

The sinc state extent is calculated natively using its existing rule:

`144 + 2 * (2 * radius + 4)` bytes, where
`radius = ceil(32 / (min(output_rate / 8000, 1) * 0.94))`.

For this fixed mono resource profile it ranges from 292 bytes to 8868 bytes.
The work requirement is always 96 bytes: native SHA uses that prefix
temporarily, and successful resampling uses its first eight bytes as the
channel accumulator. All borrowed ranges retain the common 1 MiB limit.

Caller-provided state is initialized for each load; no valid previous state is
required. Success may modify only its reported state prefix and leaves its
allocation tail intact. Runtime counters are reset when the finite resource
has been flushed. The state remains opaque workspace for this composition;
the module does not promise an owned Rust resampler object.

The identity path preserves all work bytes. The resampling path may change
work bytes 0–7; bytes from 8 onward retain their previous values. Every rejected
call preserves every mutable argument.

## Optional native phase bank

The default loader now creates one private phase bank for a nonidentity load
when the complete bank fits the existing 1 MiB profile. It calculates and
fills the bank in HIA machine code, then uses that bank throughout the original
4000-frame feed and final flush. No weights or PCM are supplied by the host.

This changes only the two emit calls in a copy of the original resource loop.
The input-frame writes, ring append, target calculation, history retirement,
flush and runtime clearing retain their original order. The shared cached
emitter visits the same ordered taps, uses exact PCM16 multiplication, writes
the same final accumulator into work bytes 0–7, and advances the same phase
fields. Complete state bytes, including first-frame/pending data, ring contents,
unused allocation tails and final work bytes, remain part of the regression
contract.

The optional allocation happens after the original key, pack, WAV, rate,
capacity and integrity admission. Identity loads allocate no bank. A bank
larger than 1 MiB, a failed `buffer.try_new`, or an unavailable prepared bank
uses the retained direct native resource loop. Allocation failure introduces
no new Core error and does not discard a valid rendering request. Every
allocated bank is exclusively borrowed while used, then its loan ends, its
entire extent is zeroed, and its owner is dropped before returning. The bank
does not survive the call and callers provide no additional arguments.

For 8000→512000 Hz, the bank has 64 phase rows and occupies 36864 bytes.
The 8001 Hz case exceeds the bank profile and still uses direct native
resampling. The mandatory original matrix includes both cases and continues
to render all 256000 output frames at the upper rate bound.

`audio/sinc_cached_kernel` contains the original four private cached-stream
helpers, moved without changing their function bytes. The existing
`sinc_cached_stream` entry points continue to call these helpers; the prepared
stream interface and its bank layout are unchanged. The 12 shared resource
admission, selection and metadata functions likewise moved unchanged into
`audio/dtmf_assets_core`. The explicitly caller-supplied-cache loader depends
on that core rather than the default loader's private allocation path.

This gives the default and explicit-cache resource closures 127 and 121
functions respectively, with no missing or changed public signatures. The
pinned hosted assembler accepts up to 256 functions; the separate cold
selfhost profile accepts 128. The initial 131-function default version did
compile with the hosted driver. The smaller dependency closure avoids adding
a function-limit blocker for selfhosting, but does not establish cold selfhost
compilation: the default closure still has 8398 operations, above that separate
profile's 8192-instruction ceiling. The explicit-cache closure has 8175
operations. Compiler limits and build gates are unchanged.

The original direct source is retained byte-for-byte in
`audio/dtmf_assets.direct.hia.in`; the cached-stream partition retains its
original source in `audio/sinc_cached_stream.unsplit.hia.in`. The two generators
pin those templates, emit the current modules and ABI manifests, and support
`--check`. Template files are authoring inputs, not additional compiled modules.

The standalone `tests/qualify_dtmf_assets_auto.py` runs every original resource
case through a preserved direct machine-code library and the current library.
It requires exact status, complete state, complete work and complete output
allocations, checks canaries and source immutability, and separately compares
PCM with the retained real Rust outputs. It records old/new wall and process
CPU time around native calls only, plus source-bound artifact receipts. Its
retained native state/output controls are checked during the original 34-case
regression, so ordinary CI does not repeat the slow old native render.

The additional owner regression intercepts allocation only during one native
load. It exercises real allocation failure at 125, 4000 and 16000 Hz, identity
and oversized-bank fallback, and admission refusals before allocation. It
checks exact native controls, zero live owners, and every byte at each free.
The interception shim performs no production audio, parsing or state logic.

## ABI

Scalar exports use the ordinary integer ABI:

| Export | Parameters | Success |
|---|---|---|
| `pc_dtmf_asset_pack_bytes` | none | 96936 |
| `pc_dtmf_asset_wav_bytes` | none | 8078 |
| `pc_dtmf_asset_work_bytes` | none | 96 |
| `pc_dtmf_asset_output_bytes` | output rate u32 | Complete PCM byte count |
| `pc_dtmf_asset_state_bytes` | output rate u32 | Required state bytes |

The two rate-dependent scalar functions return the same rate/ratio errors as
the loading operation. A size query alone does not validate a supplied pack.

| Borrowed export | Logical parameters | Success |
|---|---|---|
| `pc_dtmf_asset_verify` | pack readbuf, work mutbuf | 0; work unchanged |
| `pc_dtmf_asset_info` | pack readbuf, key u32, rate u32, info mutbuf, work mutbuf | 0; writes 64-byte info |
| `pc_dtmf_asset_wav` | pack readbuf, key u32, output mutbuf, work mutbuf | 8078 original WAV bytes |
| `pc_dtmf_asset_load` | pack readbuf, key u32, rate u32, state mutbuf, output mutbuf, work mutbuf | Complete PCM bytes written |

Keys are ordinals 0–11 in the order listed above. The info output contains
eight little-endian u64 words:

1. Selected WAV offset in the complete pack.
2. Selected WAV length.
3. PCM offset in the complete pack.
4. Original PCM byte length.
5. Original sample rate.
6. Original channel count.
7. Required complete output PCM bytes.
8. Required sinc state bytes.

For ordinal `k`, the current exact bundle has WAV offset `8078*k` and
PCM offset `8078*k + 78`. These offsets are reported after native parsing
and integrity validation, rather than accepted from host metadata.

Each readbuf/mutbuf expands to a pointer and uint64 byte length. Borrowed
exports return a uint64 with foreign-buffer ABI status in high32 and Core
result in low32. Check high32 first.

| ABI status | Meaning |
|---:|---|
| 0 | HIA body ran |
| 1 | A borrowed extent exceeds 1 MiB |
| 2 | A nonempty extent has a null pointer |
| 3 | Pointer-plus-length overflow |
| 4 | Mutable overlap with another nonempty argument |

All allocations must remain live for the call. Mutable buffers must be
mutually disjoint and disjoint from the pack. Unaligned buffers are supported.
Numeric pointer validation does not establish allocation provenance.

| Core error | Meaning |
|---:|---|
| `0x80000001` | Invalid keypad ordinal |
| `0x80000002` | Insufficient state, output, info or work capacity |
| `0x80000003` | Zero output rate |
| `0x80000004` | Wrong pack length or native digest mismatch |
| `0x80000005` | Output/input ratio outside the original admitted interval |
| `0x80000006` | Malformed selected WAV or a format outside the fixed original resource profile |

For selection operations, admission checks the key, exact pack length, selected
WAV structure, requested rate and capacities before hashing and publishing.
Consequently a malformed selected WAV may return the format error before
whole-pack integrity is examined. `pc_dtmf_asset_verify` checks exact length,
work capacity and the whole digest without parsing a selected WAV.

All checks capable of returning an error finish before state initialization or
output writes. The temporary SHA work is restored before success/failure is
returned. Successful calls preserve unused output/info tails. The complete
render is synchronous and does not offer cancellation between samples.

## Original-source qualification

The test-only oracle compiles complete unchanged original
`dtmf.rs`, `wav.rs`, `pcm.rs`, `stream.rs` and `resample.rs`, together with
the twelve unchanged original include_bytes assets. Its adapter calls
`load_dtmf_audio` directly. A small AudioError type shell supplies the derive
dependency's type shape, and the C wrapper adds output-capacity transport.
It does not reimplement resource selection, WAV parsing or resampling.

The receipt binds original source/asset hashes, copied bytes, adapter, builder,
compiler binary/version, platform and shared library. Rust 1.98.0 is test-only.
The native application imports no Rust or host math implementation.

`tests/data/dtmf_assets_original.json` retains **34 original resource/rate
cases containing 469215 PCM samples**. It includes every key at 8000 and
16000 Hz, odd-rate rounding, several lower/higher rates, and actual complete
renders at both 125 and 512000 Hz. Compression in the fixture is only a
lossless storage format; every decompressed PCM result has a recorded hash.
Normal CI requires the retained data and never generates its own expectations.

The six native tests cover those complete renders, direct-native receipts,
all twelve raw WAV selections, exact 8000 Hz PCM identity, metadata, whole-pack
digest mutations including unselected resources, native RIFF refusal paths,
all capacity classes, rate/ratio boundaries, failure atomicity, borrowed alias
guards, unaligned buffers and unchanged tails. Resampled PCM is judged at the
existing sinc envelope of at most 1 PCM16 least significant bit per sample.
The identity path requires exact bytes.

The implementation qualification passed **6/6 tests with zero skips** in
**340.899 seconds**, including the complete 512000 Hz render. It executed
**57 paired original calls** and **990430 PCM sample comparisons** across live
and retained original controls, with **0 LSB maximum observed difference**.
All 34 retained resource/rate cases passed, as did the complete integrity,
parser, capacity and owner-buffer refusal tests.

## Default phase-bank qualification

The source-bound old/new native qualification completed all **34 resource/rate
cases and 469215 PCM samples**. Return values, complete state allocations,
complete work allocations and complete output allocations were byte-identical
for every pair, including unused tails. The independent retained original Rust
PCM also matched with **0 LSB maximum observed error**.

| Completed native calls | Preserved direct loader | Default phase-bank loader |
| --- | ---: | ---: |
| All 34 pairs, summed wall seconds | 1030.464033 | 39.754298 |
| All 34 pairs, summed process CPU seconds | 940.704009 | 37.432950 |
| Complete 512000 Hz case, wall seconds | 541.439834 | 9.655565 |
| Complete 512000 Hz case, process CPU seconds | 509.147893 | 9.565762 |

The upper-bound case still renders all **256000 output samples**. Its measured
wall-time ratio was about **56.1×**; the complete paired matrix summed to about
**25.9×**. These are observations for these native calls, including admission,
bank creation and bank cleanup. Caller allocations and Python comparison are
outside timing. They are not end-to-end audio latency guarantees or a cold
selfhost compilation result.

The execution service lost the initial process during its final unfinished
direct render. Its 33 completed observations were retained unchanged. The
recovery recorder revalidated both full native receipts, the original recorder
source and the exact partial-report bytes before rerunning the remaining whole
case. The interrupted call contributes no successful observation or timing.
The final control embeds the recovery receipt; validation reconstructs and
checks the original partial bytes as well as every observation digest.

The complete source/artifact identities, timings and native state/work/output
controls are retained in
[dtmf_assets_auto_original_native.json](../tests/data/dtmf_assets_auto_original_native.json).
Its SHA-256 is
`0ecb57c38a8b122927b2a4b3e31a015791f858558f17482589947f52b9dfd422`.
The original 34-case regression compares its actual native buffers against
these controls, in addition to the unchanged Rust PCM controls. Mutation tests
reject changed output, state and work hashes, incomplete runs, altered source
identity and altered recovery provenance.

All affected regression groups passed after the native rebuild, with no skipped
tests and no removed cases:

| Regression group | Passed tests | Wall seconds |
| --- | ---: | ---: |
| Default resource loader, including 34 complete Rust/native controls | 6 | 80.407 |
| Optional allocation, template partition and evidence mutations | 3 | 34.613 |
| Explicit caller-supplied cache resource loader | 6 | 312.497 |
| Cached streaming owner | 8 | 311.545 |
| Prepared streaming owner | 14 | 228.005 |

The owner probe made 17 observed native calls: three bank allocations and
their three forced allocation failures, identity and oversized-bank loads,
and nine admission refusals. Successful banks each had one allocation and one
release; every observation ended with zero live owners and zero dirty frees.
A deliberately dirty-free positive control verified the observer itself.
The three failed allocations still matched the preserved native full-state
controls. All nine admission refusals made zero allocation requests and kept
every external buffer unchanged. The existing 1200-second global execution
budget and original resource matrix remain unchanged.

Finite differential controls do not constitute a formal proof across every
possible rate or every libm implementation. Functional completion of this
bounded loader is separate from real-time throughput and complete audio
processor/device integration.

## Rebuild and run

```sh
python3 -B hia/audio/generate_dtmf_assets.py --check

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_dtmf_assets_native.py

python3 -B hia/tests/build_dtmf_assets_oracle.py \
  --rustc /path/to/rustc-1.98.0 --output /tmp/pipecat-dtmf-assets-original

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
PIPECAT_DTMF_ASSETS_ORACLE=/tmp/pipecat-dtmf-assets-original/libdtmf_assets_oracle.so \
  python3 -B hia/tests/test_dtmf_assets_native.py
```

The complete high-rate fixture deliberately executes all 256000 output samples.
Allow several minutes for the suite on the current integer floating-point
backend. A measured 16000 Hz, 500 ms resource render on the implementation
worker took approximately 5.93 seconds and matched original Rust exactly.
This records a present throughput limitation; no real-time performance
qualification is claimed.

To explicitly regenerate retained original observations into a new file:

```sh
python3 -B hia/tests/generate_dtmf_assets_original.py \
  --oracle /tmp/pipecat-dtmf-assets-original/libdtmf_assets_oracle.so \
  --output /tmp/dtmf_assets_original.json
```
