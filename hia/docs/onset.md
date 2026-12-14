# Native mean-removed RMS onset

[audio/onset.hia](../audio/onset.hia) implements the bounded default
detect_speech_onset path from
[rust/crates/pipecat-audio/src/onset.rs](../../rust/crates/pipecat-audio/src/onset.rs).
It downmixes actual interleaved PCM16LE, preserves the original binary32
rounding step, removes each window's mean, calculates variance and square root,
and finds the first sustained run using the original strict gate comparison.

All production arithmetic, PCM traversal, edge clamping, run tracking and
publication execute in HIA. The dependency is numeric/float64_sqrt, which
includes the pinned integer implementation of binary64 arithmetic. There is no
host floating-point callback, host downmix, Python detector or Rust detector in
the emitted module. Python and Rust are used for building and independent tests.

The default entrypoint has the original 10 ms frame, 1 ms hop, -40 dB threshold,
and 50 ms minimum duration. The separate prepared entrypoint accepts integer
frame/hop/minimum-window values and a binary64 gate. **Arbitrary
detect_speech_onset_with_config preparation is not implemented:** in
particular, this module does not compute general threshold_db exponentiation.
Providing the prepared kernel does not establish a full replacement of that
custom configuration API.

## ABI

The target is the repository's pinned Linux x86-64 backend. Borrowed arguments
expand to pointer and uint64 length pairs. Borrowed entrypoints return a
uint64, with the checked foreign-buffer status in high32 and the Core result
in low32. Scalar pc_onset_scratch_bytes returns a plain uint32.

| Export | Logical arguments | Result |
| --- | --- | --- |
| pc_onset_default | PCM readbuf, sample rate u32, channels u32, scratch mutbuf, output mutbuf | Original default detector within the bounded profile. |
| pc_onset_prepared | PCM readbuf, sample rate u32, channels u32, frame u64, hop u64, minimum_windows u64, gate_bits u64, scratch mutbuf, output mutbuf | Detector with already prepared parameters. |
| pc_onset_default_config | Sample rate u32, output mutbuf | Write the four default prepared values into 32 bytes. |
| pc_onset_scratch_bytes | PCM byte count u64, channels u32 | Required mono scratch bytes or a Core error code. |

The 16-byte detector result is little-endian:

| Offset | Field | Meaning |
| --- | --- | --- |
| 0 | u32 present | 0 for None; 1 for Some(index). |
| 4 | u32 reserved | Zero. |
| 8 | u64 index | Per-channel sample index; zero when absent. |

Some(0) is distinct from None. Output has no time conversion or text
formatting. Bytes after the result prefix are unchanged.

pc_onset_default_config writes four little-endian u64 words:
frame, hop, minimum_windows, gate_bits. It always writes
minimum_windows = 50. Its zero-rate configuration values are frame/hop 1;
the detector itself returns None on a zero rate before considering these
values or channel/configuration validation.

Every borrowed extent is at most 1048576 bytes. Inputs must be immutable for the
call. Output and scratch must be mutually disjoint and disjoint from the input.
The ABI rejects excessive extents, null nonempty ranges, pointer wrap and
mutable overlap before the HIA body. Empty input/scratch may use null pointers;
unaligned live byte buffers are supported. These checks do not establish
allocation provenance or permit concurrent mutation.

## Preserved computation

### Admission and complete channel frames

After foreign-buffer admission, a zero sample rate yields None before channel
or prepared-configuration checks. An output shorter than 16 bytes cannot carry
that result and returns CAPACITY.

For nonzero rates, channels must be 1 through 32767 inclusive, matching
PcmFormat::new's PCM16 block-alignment rule. The native u32 field also rejects
values beyond the original u16 parameter range. No stricter audio-rate range
is imposed.

n = pcm_length / (channels * 2) counts only complete interleaved channel
frames. A trailing partial sample or channel frame is ignored. The original
onset function does not call PcmFormat::validate; this module does not
introduce its incomplete-frame rejection.

Prepared frame, hop and minimum-window values must be nonzero. The gate must be
nonnegative and not NaN; signed zero and positive infinity are supported.
Positive infinity and positive zero can arise from the original powf for
finite extreme thresholds, so they are not rejected as invalid results.

If n < frame, the result is None without reading PCM samples or requiring
mono scratch. If the available window count is smaller than the required run,
the result is also None without scratch. The latter is an equivalent
early-return optimization: no possible run could reach the minimum.

### Exact downmix and binary32 normalization

For each complete channel frame, the implementation performs the same steps as
the original expression:

~~~text
sum_i64 = sum(signed PCM16 channels)
mean_f64 = sum_i64 as f64 / channels as f64
mono_f32 = mean_f64 rounded to binary32, ties to even
normalized_f32 = mono_f32 / 32768.0f32
mono_f64 = exact widening of normalized_f32
~~~

The intermediate binary32 conversion matters to near-threshold decisions.
Normalizing the binary64 average directly would change some results.

Channel sums fit exactly in binary64: their magnitude is at most
32768 * 32767. A nonzero average has magnitude at least 1/32767 and at most
32768. Therefore both its binary32 rounding and subsequent division by
2^15 stay in binary32's normal range. HIA rounds the binary64 significand to
24 bits with a guard/tie-even rule, then adjusts the exponent by 15. That
power-of-two scaling is exact, so this bit operation reproduces the original
binary32 division rather than substituting a binary64 normalization. Zero
integer sums become positive zero. A single-channel division by one is exact
and is elided.

The caller supplies 8 * n scratch bytes. HIA stores the resulting binary64
bits as little-endian words, then reads those actual values during analysis.
The scratch query computes this size from complete channel frames. It does not
account for rate/configuration early-None cases; those may require no scratch.

### Default preparation and threshold

The default frame is nearest-even rounding of sample_rate / 100, clamped to
at least 1. The default hop similarly rounds sample_rate / 1000. The HIA
implementation uses integer quotient/remainder and tie-even rounding.

This preserves the original default arithmetic:
rate * 10.0 / 1000.0 and rate * 1.0 / 1000.0. A u32 rate multiplied by 10
is exactly representable in binary64. Exact half-integer cases are also
representable, and other ratios are sufficiently separated from a half to
preserve the rounding decision over the u32 domain. Retained observations also
compare 6746 rates, including all rates 0 through 5000, large boundary ranges,
the u32 maximum, and deterministic generated rates.

The default gate is the measured result from the actual original Rust
10.0_f64.powf(-40.0 / 20.0) expression:

~~~text
binary64 bits = 0x3f847ae147ae147b
~~~

This exact value is embedded in the default HIA entrypoint and checked against
the original oracle. It is not a general powf implementation.

### Windows and sustained run

With padding = frame / 2, HIA uses the original inclusive range:

~~~text
last_start = n + 2 * padding - frame
starts = 0, hop, 2*hop, ... through last_start
sample(j) = mono[clamp(start + j - padding, 0, n - 1)]
~~~

The frame's mean is calculated by sequential binary64 addition followed by
division by frame length. A second pass subtracts that mean, squares each
difference in binary64, sequentially sums those squares, and divides by the
same frame length. pc_f64_sqrt computes the RMS.

A window is voiced only when RMS > gate, with strict inequality. Equality
resets the run. Once a run reaches minimum_windows, the result is exactly
(window_index + 1 - minimum_windows) * hop. This is the original per-channel
sample index in the growing buffer; the detector does not create a streaming
history or alter the caller's input.

## Bounded profile and atomic rejection

This profile has explicit memory and computation bounds:

| Bound | Limit |
| --- | ---: |
| Each foreign-buffer extent | 1048576 bytes |
| Analyzed mono frames n | 131072 |
| Mono scratch | 8 * n, at most 1048576 bytes |
| Window work units | window_count * frame <= 2097152 |
| Detector output prefix | 16 bytes |
| Default-configuration output prefix | 32 bytes |

There are two frame passes per analyzed window, plus PCM downmix and square
root work. The work-unit limit is an admission bound, not a wall-clock
performance promise. It is evaluated for the complete possible scan even when
a particular input might have produced an earlier onset. Unsupported workloads
are explicitly rejected before PCM conversion or mutable writes.

The cheap n < frame and impossible-minimum checks precede these workload
limits, because their original result is already known to be None.
For example, a sufficiently large default frame at a high valid sample rate
can return None for a 1 MiB mono input with no scratch.

| Core result | Meaning |
| --- | --- |
| 0 | A complete Some(index) or None result was published. |
| 0x80000001 CHANNELS | Invalid channel count. |
| 0x80000002 CONFIG | Invalid prepared integer parameter or gate. |
| 0x80000003 CAPACITY | Required output or mono scratch is too small. |
| 0x80000004 PROFILE | Input-size query, mono-frame or computation limit exceeded. |

Every rejected detector call preserves the entire output and scratch. On
success, only the result prefix is published; unused output bytes and scratch
bytes beyond 8 * n are preserved. Early-None paths leave scratch untouched.
When analysis runs, scratch contains downmixed audio and may remain populated
after return. The caller retains ownership and controls its reuse/disposal.

After preflight, analysis has no allocation or recoverable failure path.
Publication occurs only when the result is known. This is synchronous API
atomicity under exclusive buffer access, not an atomic multi-byte update for
concurrent readers or a crash-recovery guarantee.

The limits are observable differences from an unbounded original Vec.
They must be handled as profile errors, not silently interpreted as None.
The crate, all custom configurations, physical audio routes and inference
models are not declared replaced by this module.

## Independent original-source qualification

[build_onset_oracle.py](../tests/build_onset_oracle.py) compiles the complete
original onset.rs and pcm.rs with Rust 1.98.0. Only inner module documentation
comments are converted to ordinary comments for include!; executable source
is unchanged. The adapter supplies the error-type shell and C buffer transport.

For prepared-gate tests, the builder also extracts the original body after
time/gate preparation without changing its downmix or window loop. Separate
observers extract the exact original mono expression and default preparation.
Receipts record the original files, extracted byte spans and hashes, adapter,
builder, compiler and artifact hashes. Prepared-body tests are distinguished
from calls through the complete original public functions.

[onset_original.json](../tests/data/onset_original.json) retains:

| Original observations | Count |
| --- | ---: |
| Complete original default detector calls | 65 |
| Complete original custom-config calls mapped to prepared HIA inputs | 96 |
| Exact-source prepared-loop calls | 39 |
| Original downmixed binary64 samples, retained as vector digests | 71686 |
| Original default configurations | 6746 |

The default detector observations include all ten existing NumPy-reference
cases, verified through the actual Rust function. The normalized vectors cover
every PCM16 value in mono, generated multichannel frames, explicit binary32
tie-even cases, and the maximum valid channel count. Input digests, recipe
hashes and original-source hashes bind the retained observations.

[The native tests](../tests/test_onset_native.py) require these retained
observations even when Rust is unavailable. An optional live oracle repeats
the paired calls; it never replaces the mandatory fixture checks. The qualified
implementation run passed all 13 tests with zero skips and 6957 live original
calls: 200 detector calls, 6746 configuration calls and 11 mono-vector calls.
The 11 vector calls compare all 71686 normalized sample bits exactly.

Additional assertions cover strict equality and adjacent gates, a decision
that would change if binary32 downmix rounding were omitted, DC removal,
signed channel cancellation, clamped edges and run resets, partial channel
frames, rate-zero precedence, short capacities, exact computation/scratch
limits, canaries, unused tails, unaligned buffers, and borrowed-ABI guards.

~~~sh
python3 -B hia/tests/build_onset_oracle.py \
  --rustc /path/to/rust-1.98.0/rustc \
  --output /path/to/new-onset-original

PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
PIPECAT_ONSET_ORACLE=/path/to/new-onset-original/libonset_oracle.so \
python3 -B -m unittest discover -s hia/tests -p test_onset_native.py -v

python3 -B hia/tests/generate_onset_original.py \
  --oracle /path/to/new-onset-original/libonset_oracle.so \
  --output /path/to/new-onset_original.json
~~~

Omitting PIPECAT_ONSET_ORACLE runs the same mandatory native/retained checks
without live Rust calls. The source-bound loader verifies direct native HIA
machine-code emission, source/dependency/ABI hashes and the compiler lock.
This evidence does not claim universal floating-point proof, complete custom
configuration support, a speech classifier, VAD model, noise suppression,
or whole-program HIA replacement.
