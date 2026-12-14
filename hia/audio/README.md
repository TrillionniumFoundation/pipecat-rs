# HIA audio primitives

`audio.hia` contains the audio computation itself in verified HIA Core v8. The
direct Linux x86-64 backend emits the machine instructions, with no C, Rust,
LLVM, or assembler translation. Python is used to build and test the artifact;
these functions execute in the emitted native library. The system linker links
that library. The only native import required by this module is `abort`, for
the compiler's internal checked-operation traps.

## Implemented behavior

| HIA function | Existing Rust behavior preserved |
| --- | --- |
| `pc_encode_ulaw`, `pc_decode_ulaw` | G.711 mu-law, including arithmetic right shift and negative near-zero quantization |
| `pc_encode_alaw`, `pc_decode_alaw` | G.711 A-law, including its sign-dependent quantization |
| `pc_pcm_to_ulaw`, `pc_pcm_to_alaw` | PCM16LE bytes to G.711; incomplete PCM samples rejected |
| `pc_ulaw_to_pcm`, `pc_alaw_to_pcm` | G.711 to explicit little-endian PCM16 bytes |
| `pc_saturating_add`, `pc_mix_audio` | Saturating signed PCM16 addition, with zero padding of the shorter stream |
| `pc_interleave_stereo_audio` | Two mono channels interleaved, stopping at the shorter channel |
| `pc_is_silence` | Inclusive sample range -20 through 20; empty input is an error |
| `pc_pcm_format_valid`, `pc_pcm_frame_count` | Positive rate, channels 1 through 32767, complete interleaved channel frames |

The source counterpart is `rust/crates/pipecat-audio/src/g711.rs` and the relevant
functions in `pcm.rs`. This is an independently callable native component. The
Rust pipeline does not yet route audio through it.

## ABI

Scalar signatures follow their HIA types and the SysV AMD64 scalar ABI:

```c
uint8_t pc_encode_ulaw(int16_t sample);
int16_t pc_decode_ulaw(uint8_t code);
uint8_t pc_encode_alaw(int16_t sample);
int16_t pc_decode_alaw(uint8_t code);
int16_t pc_saturating_add(int16_t first, int16_t second);
bool pc_pcm_format_valid(uint32_t rate, uint16_t channels);
int64_t pc_pcm_frame_count(uint32_t rate, uint16_t channels, uint64_t bytes);
```

Each borrowed buffer parameter expands to a pointer and a `uint64_t` byte
length. Each buffer is limited to 1 MiB. The caller supplies live storage of the
declared size. Mutable buffers must not overlap any other nonempty input or
output; two read-only input buffers may overlap. Unaligned data is supported.

```c
uint64_t pc_pcm_to_ulaw(const void *pcm, uint64_t pcm_bytes,
                       void *output, uint64_t output_capacity);
uint64_t pc_ulaw_to_pcm(const void *codes, uint64_t code_bytes,
                       void *output, uint64_t output_capacity);
uint64_t pc_mix_audio(const void *a, uint64_t a_bytes,
                     const void *b, uint64_t b_bytes,
                     void *output, uint64_t output_capacity);
uint64_t pc_interleave_stereo_audio(const void *left, uint64_t left_bytes,
                                   const void *right, uint64_t right_bytes,
                                   void *output, uint64_t output_capacity);
uint64_t pc_is_silence(const void *pcm, uint64_t pcm_bytes);
```

The A-law buffer signatures have the same shape as the mu-law signatures.

Always check the high 32 bits of a borrowed call's result first. They are the
compiler's ABI status: 0 means the HIA function ran; 1 means an excessive extent;
2 a null nonempty buffer; 3 pointer-plus-length overflow; and 4 mutable overlap.
Rejected ABI calls leave all buffers untouched. Numeric checks cannot prove a
pointer is live; invalid non-null native addresses remain a caller error.

With ABI status 0, the low 32 bits contain either the written byte count or one
of these errors:

| Value | Meaning |
| --- | --- |
| `0x80000001` | Incomplete PCM16 sample |
| `0x80000002` | Insufficient output capacity |
| `0x80000003` | Empty input to `pc_is_silence` |

`pc_is_silence` returns 1 for silence and 0 otherwise. Scalar
`pc_pcm_frame_count` returns the nonnegative frame count, -1 for an incomplete
channel frame, or -4 for an invalid format. It handles the complete `uint64_t`
byte-length range; a valid result is at most `INT64_MAX`.

All expected errors are detected before any output writes. Successful calls
leave capacity beyond their returned length untouched. Empty conversion input
produces zero bytes, and a zero-length range may use a null pointer.

## Verification

`hia/tests/test_audio_native.py` executes the emitted code, not a HIA interpreter.
The G.711 tests reuse the committed independent CPython `audioop` fixture corpus:
all 65,536 signed PCM16 encoder inputs per codec and all 256 decoder codewords,
through both scalar and whole-buffer APIs. Fixture provenance is documented in
`rust/crates/pipecat-audio/tests/fixtures/README.md`.

Other checks cover every PCM16 sample at saturation and silence boundaries,
random unequal-length mixing and stereo interleaving, every channel count,
`uint64_t` frame-count boundaries, unaligned buffers, output canaries,
error atomicity, exact 1 MiB limits, nulls, overflow and mutable alias rejection.

## Remaining audio work

The separate [WAV module](WAV.md) implements the PCM16 RIFF/WAVE reader and writer.
The [gain module](GAIN.md) implements float32 PCM16 scaling with exact integer
significand arithmetic and a raw float32-bit ABI.
The [stream module](STREAM.md) implements caller-owned, byte-boundary-safe PCM
decoding/reblocking state, recoverable flush failures, reset and backpressure.
The [sinc module](SINC.md) now implements bounded streaming windowed-sinc
resampling, including integer-only binary64 arithmetic and its required bounded
sin/cos approximation. Its native execution is compared with the original Rust
resampler and an independent spectral/streaming contract suite.
The [smoothing module](../docs/smoothing.md) implements the original scalar
binary64 expression with separately rounded native integer operations.
The [DTMF synthesis module](../docs/dtmf.md) implements keypad parsing and
bounded native sine-pair generation with original PCM qualification.
The [onset module](../docs/onset.md) implements default mean-removed RMS
onset and a prepared-configuration kernel with original binary32 downmix rounding.
The [DTMF resource loader](../docs/dtmf_assets.md) authenticates the original
asset pack, selects and parses each WAV, and copies or resamples its PCM in HIA.
Arbitrary custom threshold exponentiation, real-time DSP throughput,
model-based audio processing and device/network integration remain migration work. The backend
has integer and boolean scalars; floating-point behavior is supplied by the
explicitly qualified numeric implementations, rather than assumed float codegen.

## Native phase caches

The [complete-buffer cached resampler](../docs/sinc_cached.md) and
[cached DTMF resource loader](../docs/dtmf_assets_cached.md) rebuild phase tables
inside HIA. The exact PCM16 multiplication specialization preserves all output
bits; its separately paired full-resource measurements add about 1.04–1.05x
speedup over the initial cache implementation. Current fixed-resource medians
are 0.149787 seconds at 16 kHz and 0.451601 seconds at 48 kHz for 0.5 seconds
of mono input on the recorded host. The linked reports retain both baselines.

[Cached streaming process/flush](../docs/sinc_cached_stream.md) preserve the
original ring state, byte fragmentation, backpressure, flush recovery and reset.
Each applicable call rebuilds its native phase bank. A short or oversized bank
falls back to the original direct path without changing cache bytes. Complete
state/work/PCM comparisons pass; measured small-chunk service times still leave
real-time gaps, including 21.440 ms median for 20 ms mono 8-to-48 kHz chunks after the
invariant-field and scalar-accumulator optimization. The tested 8-to-16 kHz
mono 5/10/20 ms configurations now stay below chunk duration in all 60 measured
process calls per configuration.
These observations do not establish all-profile or end-to-end audio acceptance.

## Standalone audio programs

The [four static G.711 filters](../docs/audio_filters.md) use the qualified native
HIA compiler to emit complete stdin/stdout Linux ELF programs. All 74 process
cases pass, including the complete codebooks, bounded input/output failures and
real fragmented pipes. The programs collect complete input before conversion;
queued asynchronous I/O and device/provider integration remain separate work.

## Reusable prepared streaming banks

The [prepared streaming API](../docs/sinc_prepared_stream.md) computes a native
phase bank once and reuses it as an immutable read-only owner. Fourteen tests
preserve original Rust PCM and complete direct-HIA state/work behavior. All 60
measured calls per 8-to-48 kHz mono 5/10/20 ms configuration stayed below chunk
duration. The recorded stereo 44.1-to-48 kHz and 48-to-8 kHz 10 ms medians remain
16.655 ms and 15.024 ms. Bank initialization is timed separately; these are
finite host observations, with numerical provenance and ownership requirements
specified in the API contract.
