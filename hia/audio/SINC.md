# Bounded streaming sinc resampler in HIA

[sinc.hia](sinc.hia) and [sinc_math.hia](sinc_math.hia) compose integer-only
binary64 operations to port the original
[PCM16 streaming resampler](../../rust/crates/pipecat-audio/src/resample.rs).
Filtering, phase progression, retained history, independent channel processing,
PCM rounding, flush and reset execute in emitted HIA machine code.

## Resource contract

Rates are positive u32 values, output/input ratio is in [1/64, 64], and the
bounded native profile accepts 1–64 channels. The original PCM format supports
a larger channel range. Each borrowed range is limited to 1 MiB and accumulated
input is limited to 2^58 - 1 complete channel frames.

Cutoff is min(output_rate/input_rate, 1) * 0.94; radius is ceil(32/cutoff).
pc_sinc_state_bytes reports the actual state extent:
144 + 2 * channels * (2 * radius + 4) bytes. Work needs 8 * channels bytes.
All ranges must remain live and disjoint under the common borrowed ABI.

Process accepts arbitrary input byte boundaries and retains incomplete frames.
The same-rate path passes bytes through without filtering. Other rates retain
future context for the filter. Flush applies the original finite-stream
boundary policy and refuses a remaining partial channel frame. Reset starts a
new stream with the same configuration.

## API

| Export | Result |
|---|---|
| pc_sinc_configuration(input_rate, output_rate, channels) | Configuration status |
| pc_sinc_state_bytes(input_rate, output_rate, channels) | State extent or error |
| pc_sinc_init(state, input_rate, output_rate, channels) | Initialization status |
| pc_sinc_reset(state) | Reset status |
| pc_sinc_process_required(state, incoming_bytes) | Exact required output capacity |
| pc_sinc_flush_required(state) | Exact required flush capacity |
| pc_sinc_process(state, input, output, work) | Written byte count or error |
| pc_sinc_flush(state, output, work) | Written byte count or error |
| pc_sinc_snapshot(state, output) | Snapshot byte count or error |

Rates are u32, channels u16 and incoming_bytes u64. Input is readbuf; state,
output and work are mutbuf. Each descriptor expands to pointer and uint64
length. Check high32 ABI status before low32 result.

| Low32 error | Meaning |
|---|---|
| 0x80000001 | Incomplete final channel frame |
| 0x80000002 | Insufficient state, output or work capacity |
| 0x80000003 | Invalid rate |
| 0x80000004 | Unsupported channel count |
| 0x80000005 | Unsupported ratio |
| 0x80000006 | Extent or accumulated-frame bound |
| 0x80000007 | Invalid or inconsistent state |

Required queries preserve the stream. Preflight refusals preserve mutable
buffers; success preserves allocation tails. State validation checks
configuration, ring metadata, phase and counters, not pointer liveness.

## Qualification

The independent oracle compiles the original Rust PCM, stream and resample
modules; its adapter supplies the error type and observation transport.
Receipts bind original files, compiler, adapter, recorder and corpus hashes.

Fourteen tests cover 124 original stream scenarios and 609 operations, exact
state snapshots, 196,614 PCM half-boundary rounding controls, bounded trig,
chunk invariance, DC/short signals, passband/alias rejection, channel isolation,
identity, history/counter bounds, invalid states, capacities and ABI guards.

The acceptance envelope is at most 1 PCM LSB and 2.25e-16 absolute error for
the qualified trig controls. Fresh Linux x86-64 execution on 2026-12-14 passed
14 tests: 27,777 compared PCM samples, observed maximum 0 LSB, zero differing
samples, and maximum observed trig error 1.11e-16. These finite controls do not
prove universal bit-exactness. The trig helper has a bounded domain.

## Reproduce

With PIPECAT_HEPTA_ROOT set to the compiler in hia/toolchain.lock.json:

~~~sh
python3 -B hia/audio/generate_sinc.py --check
python3 -B -m unittest discover -s hia/tests -p 'test_sinc_native.py' -v
~~~

For fresh original-source comparisons:

~~~sh
python3 -B hia/tests/build_sinc_oracle.py \
  --rustc /path/to/rustc-1.98.0 --output /new/oracle-directory
PIPECAT_SINC_ORACLE=/new/oracle-directory/libsinc_oracle.so \
python3 -B -m unittest discover -s hia/tests -p 'test_sinc_native.py' -v
~~~

## Remaining work

This component does not connect transport/provider sessions, models or physical
devices. Exponential smoothing, onset and DTMF processing also remain separate
migration work. The full audio and whole-project acceptance gates remain open.
