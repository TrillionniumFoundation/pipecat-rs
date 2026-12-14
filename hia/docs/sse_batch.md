# Native HIA SSE batch publication

`services/sse_batch.hia` owns the complete `feed(network_chunk)` transaction in
HIA. One native call advances all bytes in the supplied chunk, parses every
complete event, stages its records, and decides whether to publish the batch.
The caller does not run a `feed`/`take` loop or decide which events to discard.

This closes the batch ownership gap in the lower-level
[`services/sse.hia`](sse.md) pull decoder. The original Rust
`SseDecoder::feed` returns either its entire local event vector or an error. If a
later line in a chunk is invalid, earlier events from that same call must not
escape. A successful native pull decoder alone does not provide that rule.

The batch owner imports the frozen SSE module and its UTF-8 dependency as HIA
function bodies. It reuses `_sse_process_line` for UTF-8 validation, BOM handling,
field parsing, data accumulation, and event formation. It owns the byte cursor,
CRLF transition, per-event size counter, staging, capacity decision, and commit
in HIA. Its record packing clears the same ready-event fields as `pc_sse_take`.
The build receipt binds both dependency sources and ABI contracts. There is no
host parser, host event loop within a chunk, FFI parser callback, or runtime
Python/Rust execution inside the emitted module.

## Public API

The native target is the repository's pinned Linux x86-64 HIA backend. Borrowed
arguments expand to `(pointer, uint64_length)` pairs. Borrowed entrypoints return
a `uint64`: high 32 bits are the checked borrowed-ABI status, and low 32 bits are
the Core status. Scalar `pc_sse_batch_state_bytes` returns a plain `uint32`.

| HIA entrypoint | Result |
| --- | --- |
| `pc_sse_batch_state_bytes(max_bytes: u32)` | Required state/trial prefix size, or zero for an unsupported budget. |
| `pc_sse_batch_init(state: mutbuf, max_bytes: u32)` | Initialize or explicitly reset one decoder. |
| `pc_sse_batch_pending(state: readbuf)` | `0` or `1`, using the original decoder's pending-data definition; malformed state returns `BAD_STATE`. |
| `pc_sse_batch_feed(state: mutbuf, source: readbuf, trial: mutbuf, staged: mutbuf, output: mutbuf, report: mutbuf)` | Process exactly one network chunk and publish its complete event batch on success. |

`max_bytes` is the original non-CR/LF byte budget per event, including comments,
unknown fields, and an initial BOM. The supported range is `0..=262144`.
`state_bytes = 64 + 3 * (max_bytes + 1)`, from 67 through 786499 bytes.
`state` and `trial` must each cover this prefix. Extra trailing bytes are
preserved. The state format is the frozen `SSE1`, version 1 layout described in
[`sse.md`](sse.md).

Every borrowed extent is limited to 1048576 bytes. All nonempty mutable ranges
must be disjoint from every other borrowed range, including the input. The ABI
checks lengths, nonempty null pointers, address wrap, and aliases before Core
executes. Zero-length input, staging, and output buffers may use null pointers.
`report` needs at least 32 bytes. `trial` and `staged` are exclusive caller-owned
scratch buffers; neither is a published event stream.

The batch API accepts initialized, incomplete, or terminal batch state. A
low-level pull state with an unconsumed ready event is rejected as `BAD_STATE`
without losing that event. Callers must drain it through the low-level API or
explicitly reinitialize; silently importing a previously ready event into a
new network chunk would change the batch boundary.

## Packed committed output

On success, `output[0..output_bytes]` contains `event_count` consecutive records.
Each record starts with four little-endian `uint32` values, followed immediately
by its event-name bytes and data bytes. There is no terminator or padding.

| Record offset | Field | Meaning |
| --- | --- | --- |
| 0 | `record_bytes` | `16 + event_length + data_length`, including the header. |
| 4 | `event_present` | `0` for `None`, `1` for `Some`. |
| 8 | `event_length` | Event-name UTF-8 byte length; zero when absent. |
| 12 | `data_length` | Data UTF-8 byte length. |
| 16 | event bytes, then data bytes | Byte strings without NUL termination. |

An absent event name and an explicitly empty event name remain distinct.
`data\n\n` produces `{event: None, data: ""}`; `event:\ndata\n\n` produces
`{event: Some(""), data: ""}`. Multiple data lines are joined with LF, with
the final LF removed. Incomplete events are retained in state and are not
flushed by an empty chunk or by EOF. Parsing these already committed records in
a host application is ABI decoding; the SSE protocol and publication decision
have already executed in HIA.

The output prefix is written only on success. Bytes after that prefix remain
unchanged. A successful zero-event batch leaves all output bytes unchanged.

## Report

The first 32 report bytes contain eight little-endian `uint32` values. Bytes
after the prefix are preserved.

| Offset | Field | Meaning |
| --- | --- | --- |
| 0 | `consumed` | Input committed by this call. Full chunk length on success; through the offending byte on a protocol error; zero on retryable capacity failure or batch-profile rejection. |
| 4 | `event_count` | Number of published records; zero on every error. |
| 8 | `output_bytes` | Published output prefix length; zero on every error. |
| 12 | `required_output_bytes` | Exact full batch size on success or post-parse capacity/profile rejection; zero on protocol error. |
| 16 | `pending_data` | Pending-data observation of the persistent decoder after the call. |
| 20 | `protocol_error` | `0` for none, `1` for size limit, `2` for invalid UTF-8. |
| 24 | `examined_input_bytes` | Bytes examined, including work discarded by capacity/profile rejection. |
| 28 | reserved | Always zero. |

Preflight failures leave the report unchanged. They include a short report,
malformed state, an outstanding low-level ready event, or short trial storage
for a nonterminal state. A terminal state returns its latched protocol error
with a valid report and zero consumed/examined bytes; no trial storage is needed
for that already-terminal response.

## Transaction and error behavior

After preflight, the owner copies the live state prefix into `trial`. It scans
the entire chunk on that trial, collecting complete records into `staged` when
they fit. It continues parsing and counting after staging becomes too small.
This is necessary both to report the exact complete batch size and to detect a
later protocol error. The host cannot accidentally publish a partial batch.

| Core result | Persistent state | Published output | Report / next step |
| --- | --- | --- | --- |
| `0` success | Commit fully advanced trial state. | Commit all staged records together at the call boundary. | `consumed == examined == source.length`; use all records. |
| `0x80000001 BAD_CONFIG` | Unchanged. | Unchanged. | Initialization budget is outside the supported range. |
| `0x80000002 BAD_STATE` | Unchanged. | Unchanged. | Reject malformed or outstanding-ready input state. An unreachable internal line-parser invariant failure also returns this code without publishing or committing. |
| `0x80000003 CAPACITY` | Unchanged. | Unchanged. | If preflight succeeded, report exact required size. Provide sufficient staging and output and retry the identical input chunk. |
| `0x80000004 TOO_LARGE` | Commit the failed trial state and latch terminal size error. | Unchanged; publish zero records. | Report consumed/examined through the offending non-newline byte. Explicit reinitialization is required. |
| `0x80000005 BAD_UTF8` | Commit the failed trial state and latch terminal UTF-8 error. | Unchanged; publish zero records. | Report consumed/examined through the offending line terminator. Explicit reinitialization is required. |
| `0x80000006 BATCH_LIMIT` | Unchanged. | Unchanged. | The valid complete batch needs more than 1048576 packed bytes. Exact size is reported; a larger buffer cannot fit this ABI profile. |

For `CAPACITY` and `BATCH_LIMIT`, `consumed` is zero even though
`examined_input_bytes` is the full chunk length. Pending state is the original
state; input must not be advanced. Scratch contents may have changed and may be
discarded. Retrying starts by copying the unchanged live state again.

A size/UTF-8 error takes precedence over an earlier staging shortage or packed
batch limit. Earlier events in that same call are discarded. Committing the
failed decoder state preserves the original Rust observation at the first
error, including whether data remains pending. **This module does not claim
that reusing the original Rust decoder after an error is equivalent.** HIA
explicitly makes either protocol error terminal: later calls return the same
error, consume no input, and publish nothing until `pc_sse_batch_init` resets
the decoder. Service callers must terminate that stream on the error path.

Previously successful calls remain published when a later call fails. Atomicity
is per supplied chunk. This API deliberately does not split an oversized chunk
into smaller successful calls, because doing so would move the error boundary
and could expose events the original single Rust call would discard.

Publication is an API-level transaction under exclusive access to the borrowed
buffers. The caller observes the result after return. It is not an inter-thread
atomic memory update or crash-recovery protocol; the caller must not observe or
modify these buffers concurrently. The native path performs no allocation and
has no fallible operation after its final capacity checks.

## Bounded capacity

The 1 MiB input ABI does not imply that every legal input chunk fits in the
1 MiB packed output ABI. Empty data events still need a 16-byte output header.
For example:

| Input | Input bytes | Packed output bytes | Result with 1 MiB staging/output |
| --- | ---: | ---: | --- |
| `data\n\n` repeated 65536 times | 393216 | 1048576 | Success, all 65536 records committed. |
| `data\n\n` repeated 65537 times | 393222 | 1048592 | `BATCH_LIMIT`, zero records, live state/output unchanged. |

The owner continues counting even when no staging bytes are available, so the
reported requirement is exact for a protocol-valid chunk. With at most 1 MiB
of input and the bounded carried state, the record-count and required-size
counters fit in `uint32`; the input loop produces at most one record per
examined byte. The profile limit is an explicit supported-domain restriction,
not an assertion that the unbounded Rust `Vec` has been reproduced for all
possible chunks. Applications must choose supported network chunk sizes or
handle this rejection at the stream boundary without publishing the rejected
batch.

## Native qualification

`hia/tests/test_sse_batch_native.py` calls `pc_sse_batch_feed` exactly once per
network chunk. Its Python code supplies foreign buffers and decodes only the
committed record ABI. It contains no loop over the lower-level `pc_sse_feed` or
`pc_sse_take` entrypoints to implement batch semantics.

The suite covers:

- The 2015-case unchanged-Rust observation corpus from
  `hia/tests/data/sse_original.json`, with source SHA-256 binding, arbitrary byte
  splits, event metadata, UTF-8, limits, and pending observations through the
  first error.
- A successful event followed by invalid UTF-8 or size overflow in the same
  native call; zero records escape even if their staged bytes exist.
- A later protocol error after zero staging capacity and after a batch would
  already exceed the packed profile limit.
- Capacity rejection in either staging or output, exact required byte counts,
  unchanged persistent state/output, and exact-capacity retry with carried
  partial line data.
- The exact 1 MiB packed-output boundary, the next 16-byte record's explicit
  rejection, a maximum-budget event, and a full 1 MiB newline-only input with a
  zero-byte event budget and no output storage.
- Every two-way split and 40 deterministic multiway splits of a stream with an
  initial BOM, CRLF, overwritten event names, empty `Some` versus `None`,
  multiline data, and multibyte UTF-8.
- EOF/empty-chunk pending behavior, prior-call publication isolation, terminal
  error/reset, malformed state, short preflight buffers, and low-level
  outstanding-ready-state rejection.
- Borrowed-ABI null/range/wrap/alias rejection plus input immutability, unused
  tails, and allocation canaries on the native calls.

Run with the repository's pinned compiler:

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
PYTHONDONTWRITEBYTECODE=1 \
python3 -B -m unittest discover -s hia/tests -p test_sse_batch_native.py -v
```

The loader requires direct HIA machine-code receipts and verifies the source,
ABI, dependency inputs, compiler lock, and shared-library hashes. Its hosted
build/test driver is not part of the emitted production path.

The initial qualified run passed all 15 tests, including the complete 2015-case
Rust corpus, with zero skipped tests. The frozen SSE dependency was unchanged.

This module closes native SSE per-chunk batch ownership. HTTP/TLS clients,
network reads, provider-specific JSON mapping, async cancellation, and the
surrounding service lifecycle still require their own end-to-end HIA
integration and qualification. This result is not a whole-program HIA claim.
