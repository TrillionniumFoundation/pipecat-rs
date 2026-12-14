# Native Bedrock received-chunk and EventStream record driver

`services/bedrock_records.hia` composes received-byte accumulation, prelude
admission, complete AWS EventStream records and the frozen native
`ConverseDecoder`. The entire producer-to-decoder call, including temporary
record ownership, executes in direct HIA machine code.

The implemented boundary corresponds to the received-byte loop and EOF handling
inside original `pipecat-aws-bedrock::client::BedrockClient::run_stream`.
It does not implement HTTP/TLS, authentication, response acquisition, task
scheduling, actual channel sends, ConsumerClosed errors, timeouts, or
`BedrockStream::next`/Drop behavior.

## Native composition and limits

There are eight new HIA functions. The sole direct dependency is
`services/bedrock_stream`, including its qualified AWS EventStream, JSON
Value/access/string, base64 and UTF-8 dependencies. The complete closure has
**124 functions** under the pinned compiler's 128-function limit. No compiler
limit was changed.

The feed export uses **eight borrowed ranges**, the existing maximum, with
16 pointer/length ABI arguments. This shape was compiled and executed; it is
not a proposed interface awaiting backend support.

All borrowed extents remain at most **1 MiB**. This covers each received chunk,
the frame buffer, retained content and event data independently. Original
defaults permit larger events and retained output; this profile does not
qualify those larger extents. The cumulative response counter remains uint64
and can account for many individually bounded chunks.

A complete event whose declared size exceeds the caller's frame capacity
produces a resource-capacity result after its prelude is validated. If that
declared size exceeds 1 MiB while the configured max_event allows it, growing
within this profile cannot satisfy the record; use another qualified storage
profile or stop the operation. It is not relabeled as an original malformed
prelude merely because the native profile is smaller.

## Whole-chunk admission and publication order

The original loop charges the **entire incoming HTTP chunk** against its
cumulative response limit before decoding any record from that chunk. The
native API preserves this with a separate begin operation:

1. Call begin with the complete received chunk. It checks and charges that
   chunk once, before any of its bytes are dispatched.
2. Repeatedly call feed with the **same complete, immutable chunk**. The state
   stores an absolute byte cursor; do not pass just the unconsumed suffix.
3. Each successful record result publishes the events from at most one complete
   EventStream record. Copy or hand off all returned event rows in order before
   reusing output buffers or calling feed again.
4. A more result means the entire chunk has been consumed without another
   complete record. Call begin for the next chunk, or finish at clean EOF.

Calling begin again while accepted bytes remain returns BUSY without charging
them a second time. A resource rejection during feed preserves the cursor,
frame prefix, decoder state, retained bytes and outputs; retry feed after
capacity becomes available, without another begin.

**Chunk boundaries are semantic for the response-limit/error order.** Do not
coalesce or split begin boundaries and then claim the same original publication
order around a cumulative response-limit failure. Rechunking a successful
unlimited stream preserves record contents, but may change which earlier
records were published before a later oversized-chunk rejection.

A later prelude/record/JSON/sequence error never retracts events returned by
earlier feed calls. An error in the current record publishes no events from
that record. Conversely, a whole-chunk response-limit rejection publishes none
of that chunk's records, even if its prefix contains otherwise valid records.

The output-capacity transaction is at the decoder's event-vector boundary.
A single record can return ContentStarted followed by TextDelta/ThoughtDelta.
The original client subsequently awaits each channel send separately. This
module does not model per-event channel acceptance, a receiver closing between
those sends, or the lifetime of an external queued event. Those remain required
integration work; the caller must preserve any returned rows awaiting handoff.

## Logical ABI

| Export | Logical arguments | Core success |
|---|---|---|
| `pc_bedrock_records_init` | accumulator mutbuf, decoder mutbuf, retained mutbuf, max_event u64, max_output u64, max_response u64 | 0 |
| `pc_bedrock_records_begin` | accumulator mutbuf, complete_chunk readbuf | 0 |
| `pc_bedrock_records_feed` | accumulator mutbuf, frame mutbuf, complete_chunk readbuf, decoder mutbuf, retained mutbuf, event_meta mutbuf, event_data mutbuf, progress mutbuf | 0 more, 1 record |
| `pc_bedrock_records_finish` | accumulator mutbuf, frame mutbuf, decoder mutbuf, retained mutbuf, event_meta mutbuf, event_data mutbuf, progress mutbuf | 2 completed |
| `pc_bedrock_records_cancel` | accumulator mutbuf, frame mutbuf, decoder mutbuf, retained mutbuf | 0 |

Each logical buffer expands to a pointer and uint64 byte length. Borrowed
exports return uint64 with foreign status in high32 and Core result in low32.
Check high32 first:

| High32 | Meaning |
|---:|---|
| 0 | HIA function ran |
| 1 | An extent exceeds 1 MiB |
| 2 | Null pointer for a nonempty extent |
| 3 | Pointer-plus-length wraps |
| 4 | A mutable range overlaps another nonempty range |

The caller provides live allocations and serializes access to each state pair.
Numeric pointer guards do not prove provenance, pointer liveness, immutable
chunk identity between separate calls, or synchronization. All mutable buffers
are exclusive. The complete chunk may move to another live allocation between
calls only if its bytes and length are unchanged.

Accumulator state needs **96 bytes**; decoder state needs **33,024 bytes**.
Init clears those fixed prefixes and the entire retained buffer, preserving
extra state capacity. It does not receive or read the frame buffer, whose used
length starts at zero. Both state buffers and the retained/frame prefixes are
opaque between calls and must remain paired.

The stored configured limits are retained exactly as uint64, including zero.
This boundary does not repeat original `BedrockConfig`/`BedrockLimits`
constructor validation; upstream validation remains required when replacing the
original client call path. The event/output fields in the paired decoder must
match the accumulator configuration.

## Success results and progress schema

A **more (0)** result publishes only progress. Event metadata/data are untouched.
The chunk cursor equals its full length. A partial prelude or body may remain
in the frame prefix for the next chunk.

A **record (1)** result publishes the frozen decoder's complete event metadata
schema, even when that record emits zero events. The record frame is consumed
and the next target is 12 prelude bytes. The cursor may still be inside the
accepted chunk; call feed again with that same full chunk.

A **completed (2)** result comes only from finish and publishes the decoder's
Completed event. It transitions the accumulator to done and clears the used
retained state according to the frozen decoder contract.

Progress needs at least 32 bytes. It is written only on success, preserves its
unused tail, and contains these little-endian fields:

| Offset | Type | Meaning |
|---:|---|---|
| 0 | u32 | Absolute consumed-byte cursor in the current accepted chunk |
| 4 | u32 | Current full chunk length |
| 8 | u32 | Bytes retained in the partial frame |
| 12 | u32 | Current frame target: 12 or the validated complete record length |
| 16 | u32 | Events published by this call, 0–2 |
| 20 | u32 | 1 for a completed record, 0 for more or EOF completion |
| 24 | u64 | Total successfully admitted incoming chunk bytes |

The maximum event metadata capacity remains **33,056 bytes** and event_data
capacity need not exceed the retained-pool capacity. The complete schema is
specified in `bedrock_stream.md`; this driver does not wrap, reinterpret or
host-serialize those events.

## Errors and atomicity

Additional Core errors are:

| Low32 | Meaning |
|---|---|
| `0x80000601` | Invalid accumulator/decoder state, buffer pairing/configuration mismatch, or wrong chunk length |
| `0x80000602` | BUSY: accepted chunk bytes still need consumption |
| `0x80000603` | Terminal done/failed producer |
| `0x80000604` | Explicitly cancelled producer |
| `0x80000605` | Insufficient frame, retained, event output or progress capacity |
| `0x80000606` | Native temporary allocation failed |
| `0x80000610` | Original Bedrock response exceeds configured limit |
| `0x80000611` | Original invalid Bedrock EventStream prelude |
| `0x80000612` | Original truncated Bedrock EventStream record at EOF |

All original decoder semantic errors retain the codes in
`bedrock_stream.md`, including output limits, tool/finish mismatch,
unsupported variants and provider exceptions. Its capacity/allocation/state
resource codes are mapped into this driver's corresponding codes.

- ABI, state, BUSY, terminal, capacity and allocation failures preserve caller
  bytes. The already-admitted chunk's cumulative charge is not repeated or
  rolled back when a later feed capacity check fails.
- Prelude or decoder semantic failure makes the producer terminal failed and
  records its error code. Event output and progress buffers are unchanged.
  The decoder poisons itself only according to its own original event/finish
  semantics; prelude failure never calls it.
- The failed call leaves the prior caller frame/retained prefix intact. Partial
  trial mutations are unobservable after the producer becomes terminal.
  Already published outputs are caller-owned and remain available.
- Source bytes and unused output/state/frame tails are preserved.
- Reset uses init. It initializes a new producer/decoder pair and clears the
  retained buffer. After a partial/failed stream, use cancel first if the old
  frame prefix needs explicit erasure before reuse.

Finish refuses an active unconsumed chunk with BUSY. At actual EOF it rejects
a nonempty partial frame as TRUNCATED **before** calling decoder finish, even
when the decoder itself could otherwise emit a completion. Decoder finish
errors make the outer producer failed, matching a terminated original
run_stream call. Output-capacity/allocation failures leave finish retryable.

## Explicit native cancellation

Cancel is a synchronous lifecycle operation for this byte/decoder boundary.
It clears the used frame and retained prefixes, clears decoder slots and
completion reason storage, and makes both decoder and producer terminal.
Further begin/feed/finish calls report CANCELLED. Repeated cancellation is
idempotent. Cancelling an already completed producer leaves its done state
unchanged.

Cancel does not revoke previously returned event buffers. It does not interrupt
an in-progress call, wake a Tokio task, abort a task, close a receiver, or drain
an external queue. In the original `BedrockStream::next`, cancellation
also discards undelivered queued events; an eventual native queue/session owner
must implement that behavior. The present tests qualify only the explicit
synchronous state/erasure operation and its retry/terminal guards.

## Frame ownership and bounded implementation

Feed stages a 96-byte accumulator owner and a native frame owner sized to the
smaller of caller frame capacity and the old prefix plus remaining chunk bytes.
The staged prefix is copied from caller storage. Appending consumes at most the
current target. At exactly 12 bytes, the frozen private prelude primitive
validates structure/header bounds/CRC, followed by the original max_event test.
Only then is the declared record length used as a target or capacity request.

That primitive reads only the first 12 bytes. The full native owner can also
contain later bytes; this helper is called only after the complete 12-byte
prefix is present. It is never given a short prelude.

At a complete record, a native owner of the **exact record length** is created,
filled from the staged prefix, borrowed read-only and passed directly to
`pc_bedrock_stream_event`. The caller's decoder and retained buffers
remain inside native calls throughout. There is no host extraction, JSON
parsing, EventStream validation or per-record dispatch callback between these
operations.

On success, the cursor/frame state commits. A completed record clears the old
caller frame prefix; a partial record copies the new prefix while preserving
unused capacity. All temporary owners, including exact-record copies, are
cleared and freed on every return path. The test allocator interposer verifies
the exercised cleanup paths. This is not constant-time or stack/register
erasure qualification.

Staging copies the current prefix on each feed transaction. Work therefore
depends on prefix size as well as newly supplied bytes; repeatedly feeding tiny
chunks can produce quadratic aggregate copying for a large record. No
zero-copy or throughput qualification is claimed. Capacity remains bounded.


## Opaque accumulator layout

This layout is provided for ABI review and diagnostics. Callers must use the
exports to change state rather than manufacture transitions.

| Offset | Type | Meaning |
|---:|---|---|
| 0, 4 | u32 | Magic 0x31524342 and version 1 |
| 8 | u32 | Mode: idle 0, active chunk 1, done 2, failed 3, cancelled 4 |
| 12, 16 | u32 | Current target and retained frame byte count |
| 20, 24 | u32 | Admitted current chunk length and absolute cursor |
| 28 | u32 | Reserved |
| 32 | u64 | Cumulative admitted response bytes |
| 40, 48, 56 | u64 | Configured max_response, max_event and max_output |
| 64, 72 | u64 | Successfully processed record count and returned event count |
| 80 | u32 | Terminal error/cancellation code |
| 84–95 | bytes | Reserved |

A live idle state has cursor equal to chunk length; an active state has
unconsumed bytes. A persisted partial frame always has fewer bytes than its
target. A body target has a previously admitted 12-byte prelude. Structural
checks verify these bounds and configuration agreement with the paired decoder.
They do not authenticate externally forged state as a valid prior history.

## Original-source qualification

The oracle compiles the full unchanged original Bedrock, services and AWS-common
crates. It extracts the entire original run_stream method plus its exact
protocol/transport helpers as byte-identical source spans. A test-only response
stub supplies already-received ready chunks; it makes no network calls.

The extracted method then executes its original cumulative limit checks,
prelude validation, complete-record decode, EOF behavior and ordered sends
through a real bounded Tokio mpsc channel. A concurrent test consumer drains
that channel, so events published before a later parsing/limit error are retained
in their original order. The original public ConverseDecoder and EventStream
codec are used without replacement.

The response stub bypasses actual response acquisition, request preparation,
HTTP status/header handling and transport failures. The consumer remains open;
ConsumerClosed behavior and cancellation-driven queue draining are not part of
this oracle. These are deliberate boundary qualifications, not full async
client execution.

The deterministic compressed fixture retains **870 chunk sequences**, the exact
original stdout, and every input/output observation. It covers every two-way
split of the representative stream, one-byte/empty/multi-record chunks,
seeded interleaved blocks, whole-chunk response-limit order, later CRC errors,
malformed/oversized preludes, truncated EOF, u64 limits, an exact 1 MiB received
chunk and an exact 1 MiB record completed after a one-byte final fragment.

The 11 native tests also qualify frame/retained/output/progress backpressure,
cursor retries, no double charging, busy EOF, cancellation/reset state,
all eight foreign ranges and all 28 overlapping-range pairs, state binding,
native receipts and deterministic regeneration. A test-only allocator shim
sweeps every allocation point on 17 successful/rejecting paths, proving unchanged
caller bytes after allocation failure, no live temporary owners and no dirty
frees on those paths.

Original source spans, full source snapshot, lock, resolved dependency versions
and checksums, emitted probe, bridge, Rust 1.99.1 artifact and exact transcripts
are bound in the retained receipt. The archive uses gzip mtime zero and an
empty filename; no sample or transcript is dropped to reduce its size.

## Reproduction

```sh
python3 -B hia/tools/build.py \
  --hepta /absolute/path/to/Hepta-pinned \
  --module services/bedrock_records \
  --output /absolute/path/to/records-build

PIPECAT_HEPTA_ROOT=/absolute/path/to/Hepta-pinned \
PIPECAT_HIA_BUILD_DIR=/absolute/path/to/records-build \
TMPDIR=/absolute/path/to/tmp \
python3 -B -m unittest discover -s hia/tests -p test_bedrock_records_native.py -v

TMPDIR=/absolute/path/to/tmp \
python3 -B hia/tests/build_bedrock_records_oracle.py \
  --output /absolute/path/to/new-records-original \
  --cargo /absolute/path/to/cargo \
  --rustc /absolute/path/to/rustc
```

The oracle builder can copy an existing compatible test-only Cargo target cache
into its fresh output directory with `--target-cache`. It never mutates
the earlier cache/oracle and verifies all resolved dependencies against the
original Cargo.lock.
