# Incremental SSE decoding in HIA

[services/sse.hia](../services/sse.hia) ports the byte-stream behavior of the
original [Rust SSE decoder](../../rust/crates/pipecat-services/src/sse.rs).
Parsing, UTF-8 admission, line state, event accumulation, and backpressure
decisions run as directly emitted HIA machine code. This module does not
establish an HTTP connection or decode provider-specific JSON.

The original returns a vector of events from each network chunk. This ABI
retains at most one completed event and exposes a consumed-input cursor.
Iterating feed and take reconstructs the original successful event vector
while allowing downstream capacity to stop further input consumption.

## Preserved parsing rules

- LF, CR, and CRLF terminate lines, including a CRLF split across calls.
- UTF-8 is checked only when a whole line is available. Multibyte sequences
  may span any number of calls. Invalid UTF-8 in comments and ignored fields
  is still rejected.
- Only a BOM at the beginning of the first successfully decoded line is
  removed. A later BOM is ordinary text.
- The first colon separates field and value. Exactly one leading ASCII space
  is removed from the value; additional spaces and colons remain.
- The event field replaces the optional event name, including with an empty
  string. Each data field appends its value and one LF. Comments, id, retry,
  unknown names, and case variants are ignored.
- A blank line dispatches only after at least one data field. The last appended
  LF is removed. A data field without a colon, with an empty value, or with
  only one space after its colon dispatches an empty data string.
- A blank line also clears an event name with no data and resets the byte
  budget. That budget counts all non-CR/non-LF bytes, including comments,
  ignored fields, and the initial BOM. It excludes line delimiters.
- EOF does not flush a partial record. The pending query matches the original
  nonempty-line-or-has-data observation. A terminated event-only line is not
  pending; an unterminated comment or event line is pending.

The supported event budget is **0 through 262,144 bytes**. The original Rust
constructor accepts a machine-size budget; larger profiles are outside this
HIA ABI. This bound keeps retained storage inside the existing 1 MiB foreign
buffer contract.

## Public ABI

Each readbuf/mutbuf expands to a pointer and a uint64 byte length. Borrowed
functions return uint64: upper 32 bits are the compiler ABI status; only when
they are zero should the low 32-bit result below be interpreted.

~~~text
pc_sse_state_bytes(max_bytes: u32) -> u32
pc_sse_init(state: mutbuf, max_bytes: u32) -> u32
pc_sse_feed(state: mutbuf, input: readbuf, report: mutbuf) -> u32
pc_sse_take(state: mutbuf, event: mutbuf, data: mutbuf,
            report: mutbuf) -> u32
pc_sse_pending(state: readbuf) -> u32
~~~

State size is 64 + 3 * (max_bytes + 1), or zero for an unsupported budget. The
largest state needs 786,499 bytes. Init requires that many bytes and initializes
only that prefix. Reinitialization is an explicit reset that discards any
retained input or completed event.

Pointers must refer to live storage for the declared extents. Mutable ranges
must be disjoint from every other nonempty argument. One owner must serialize
calls and preserve the state allocation until final use.

### Feed and input ownership

Feed returns zero when it consumes the complete supplied input, or one after
retaining the first completed event. Its 16-byte report contains four
little-endian u32 values:

| Word | Meaning |
|---|---|
| 0 | Input bytes consumed in this call |
| 1 | Completed event ready: zero or one |
| 2 | Event-name output length, zero unless ready |
| 3 | Data output length, zero unless ready |

The consumed count includes the line delimiter completing an event and can
stop between CR and LF. Saved state handles the remaining LF when input
resumes. While an event is ready, feed returns one with consumed zero and
leaves decoder state unchanged.

The caller must successfully take the event before resuming input. It retains
and resubmits only the suffix beginning at the returned cursor. Resubmitting
the original complete chunk would duplicate consumed bytes. Only the first
16 report bytes are written. A zero feed result does not mean EOF or a complete
record; query pending at EOF.

### Take and backpressure

Take requires output capacities at least as large as the lengths reported by
feed. Its report contains four little-endian u32 values:

| Word | Meaning |
|---|---|
| 0 | Event name present: zero for None, one for Some |
| 1 | Event-name bytes written |
| 2 | Data bytes written |
| 3 | Reserved zero |

None and an explicitly empty event name both need zero event-name bytes; word
zero distinguishes them. Data can also be empty. Outputs contain UTF-8 bytes
without a terminator. Capacity after the written prefixes is untouched.

Successful take returns zero and releases the ready slot. Insufficient output
or report capacity returns CAPACITY without changing state or any output byte.
The same event can be retried with larger buffers. With no event ready, take
returns two and writes nothing.

Pending returns zero or one without dispatching or changing state. An event
already in the ready slot is complete, so pending is zero; it still needs to be
taken before ending the stream.

### Errors and the original batch contract

| Low 32-bit result | Meaning |
|---|---|
| 0x80000001 | Unsupported initialization budget |
| 0x80000002 | Invalid or inconsistent state header |
| 0x80000003 | Insufficient state/report/output capacity |
| 0x80000004 | Non-newline event byte limit exceeded |
| 0x80000005 | Invalid UTF-8 in a completed line |

Configuration, capacity, state-admission, and compiler ABI rejections leave
state and outputs untouched. Protocol errors are incremental: earlier bytes
have already changed state. The report counts consumed bytes including the
offending byte or line delimiter. Protocol errors latch the decoder until an
explicit init; later feed calls return the same error with consumed zero.
Continuing a failed original Rust decoder is not qualified by this terminal
error policy. The original application aborts streams on these errors.

A separate distinction matters when reproducing the original feed method:
Rust discards its local event vector if a later byte in that same call fails.
A streaming consumer may already have taken earlier events. To preserve the
original per-call behavior, a batch adapter must withhold events from each
caller-selected network chunk until that entire chunk succeeds, and discard
that chunk's retained events on failure. Native tests apply this adapter and
compare event vectors, errors, and pending observations against the unchanged
Rust decoder. Immediate publication of each take is a streaming API choice
and does not claim the original batch-error equivalence.

## Opaque state layout

| Byte offset | Little-endian u32 |
|---|---|
| 0, 4 | Magic SSE1, version one |
| 8, 12 | Maximum event bytes, required state length |
| 16, 20, 24 | Line, event-name, and data lengths |
| 28 | Current non-newline event byte count |
| 32, 36 | Has data, event name present |
| 40, 44 | Skip following LF, first line |
| 48, 52 | Ready slot, terminal error: zero, one size, two UTF-8 |
| 56, 60 | Reserved zero |

Three regions of max_bytes + 1 bytes follow the header: line, event name, data.
Incomplete data includes its appended LF; ready data excludes the last LF.
Validation checks capacities, lengths, flags, ready/incomplete consistency,
and retained-length accounting before use. Modifying private state bytes is
not a supported application interface.

## Independent qualification

The test-only [Rust bridge](../tests/sse_oracle.rs) includes the original
sse.rs unchanged. The [oracle builder](../tests/build_sse_oracle.py) compiles
it with rustc, executes fixed and seeded cases, and records source hashes and
observations in [sse_original.json](../tests/data/sse_original.json).
Ordinary native tests check those hashes and execute HIA against the committed
results. They do not require Rust or a network connection.

~~~sh
python3 -B hia/tests/build_sse_oracle.py \
  --output /path/to/new-sse-oracle \
  --fixture hia/tests/data/sse_original.json

PIPECAT_HEPTA_ROOT=/path/to/pinned-Hepta \
  python3 -B -m unittest discover -s hia/tests \
  -p 'test_sse_native.py' -v
~~~

The qualified corpus contains 2,015 original Rust executions. All nine native
contract tests pass against the directly emitted module.

Tests cover every split of representative BOM/Unicode/multiline streams,
one-byte feeds, all 256 single-byte substitutions, seeded mixed fields,
original error-vector behavior, CRLF suspension at a ready event, empty data
and event names, repeated events, exact/over-limit budgets, partial UTF-8 at
EOF, output backpressure and retry, 256 KiB event and 1 MiB input boundaries,
corrupt state, unchanged suffixes and canaries, and borrowed ABI null,
overflow, and alias guards.

Build/test orchestration remains Python and the oracle is test-only Rust.
Neither implements the native parser at runtime. HTTP/TLS, provider protocol
events, reconnection, retry scheduling, cancellation, and live provider
acceptance remain separate integration work.
