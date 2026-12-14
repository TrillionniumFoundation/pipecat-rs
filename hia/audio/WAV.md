# Native HIA PCM16 RIFF/WAVE

`wav.hia` replaces the in-memory PCM16 writer in `pcm.rs` and reader in `wav.rs`
with integer HIA code. It writes explicit little-endian fields and copies bytes
without alignment assumptions. No codec, Python, Rust, or C function implements
these operations inside the emitted library.

The writer preserves the original behavior: it drops only the final incomplete
channel frame, writes a 44-byte PCM16 header, and validates sample rate, channel
count and the 32-bit byte rate. The reader accepts ordinary format-code-1 PCM16
RIFF/WAVE, skips unknown chunks with required odd-byte padding, accepts extended
`fmt ` chunks, and handles `data` before `fmt `. Duplicate or missing format/data
chunks, unsupported encoding, inconsistent rates/alignment, truncated chunks,
and incomplete channel frames are errors. Bytes beyond the declared RIFF extent
are ignored, as in the existing Rust implementation.

## Public functions

```c
uint64_t pc_pcm_to_wav(const void *pcm, uint64_t pcm_bytes,
                       void *output, uint64_t output_capacity,
                       uint32_t sample_rate, uint16_t channels);
uint64_t pc_read_pcm16_wav(const void *wav, uint64_t wav_bytes,
                          void *info, uint64_t info_capacity);
uint64_t pc_wav_to_pcm(const void *wav, uint64_t wav_bytes,
                      void *output, uint64_t output_capacity,
                      void *info, uint64_t info_capacity);
```

The borrowed-buffer ABI has the same high-32-bit status and 1 MiB per-buffer
limit documented in [README.md](README.md). All mutable ranges must be disjoint
from nonempty input and other mutable ranges. ABI rejection and ordinary input
errors leave every output byte unchanged. Successful calls preserve unused
output capacity.

With ABI status 0, the low 32 bits return the WAV byte length for the writer or
PCM byte length for either reader. Error values are:

| Value | Meaning |
| --- | --- |
| `0x80000001` | PCM data is not a whole interleaved channel frame |
| `0x80000002` | Insufficient output or metadata capacity |
| `0x80000004` | Invalid rate or channel count |
| `0x80000005` | PCM byte rate overflows `uint32_t` |
| `0x80000006` | Malformed or unsupported RIFF/WAVE container |

The metadata buffer must hold at least 24 bytes. Fields are serialized without
native structure padding:

| Byte offset | Type | Meaning |
| --- | --- | --- |
| 0 | little-endian u64 | PCM offset in the original WAV input |
| 8 | little-endian u64 | PCM length in bytes |
| 16 | little-endian u32 | Sample rate |
| 20 | little-endian u16 | Channels |
| 22 | little-endian u16 | Bytes per interleaved channel frame |

`pc_read_pcm16_wav` validates the entire declared container and produces metadata
without copying samples. `pc_wav_to_pcm` also copies the validated PCM payload
into caller-owned output. The same parser implements both, including all trailing
chunks; finding a valid `fmt ` and `data` pair does not bypass later validation.

## Execution checks

The `WavNativeTests` in `hia/tests/test_audio_native.py` execute the emitted native
code against the committed `stereo.wav` golden and Python's independent `wave`
writer over randomized rates, channel counts, and trailing partial frames.
Additional cases cover every truncated prefix, data-before-format, odd unknown
chunks, extension fields, extra bytes beyond RIFF, duplicate/missing chunks,
format corruption, byte-rate overflow, insufficient capacity, alias rejection,
unaligned buffers, canaries and error atomicity.
