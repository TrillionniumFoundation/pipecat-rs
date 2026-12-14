# Native complete ordered start strategies

`start_full.hia` implements the complete synchronous five-kind
`UserTurnStartStrategies` policy list from
[strategies.rs](../../rust/crates/pipecat-turns/src/strategies.rs): VAD,
Transcription, External, MinWords, and WakePhrase. It includes ordering,
all-gate timeout events, per-gate keepalive, start/stop notifications, reset and
cleanup, realtime Transcription removal, deadline queries, and proposal
resolution queries.

This separately named profile preserves the published four-kind `start.hia`
interface and standalone `wake.hia` interface. The owning pipeline still
supplies frames and monotonic timestamps, schedules polling, applies returned
decisions, and changes context aggregation. This module does not implement the
asynchronous pipeline, task scheduler, callbacks, or surrounding controller
start/stop orchestration.

## Native implementation and bounded domain

All decisions, word counting, UTF-8 validation, Wake accumulation and matching,
Unicode 16 classification/simple folding, regex constructor size admission, and
state changes execute as direct HIA machine code. The linked inputs are native
HIA from `turns/wake_support`, `turns/wake_unicode`, and `protocol/utf8`. There are
no Rust, C, Python, or regex-engine callbacks.

The pinned compiler exposes no borrowed sub-buffer primitive.
`generate_start_full.py` therefore authors a closed, arena-relative copy of the
reachable standalone Wake functions. It adds an explicit origin and virtual
extent to the existing buffer descriptor, rebases state loads/stores and
little-endian state access, and carries those values across stateful calls and
control-flow edges. It does not manufacture another buffer descriptor. Outer
validation proves each physical range before private gate operations. Text,
configuration, and output descriptors retain their independent extents. The
default suite checks the generated file byte for byte.

The native domain is zero through 64 strategies and at most 64 total Wake
phrases. Each gate has 1..64 phrases of at most 250 Unicode scalar values each;
the original aggregate 64000-byte phrase limit follows from these bounds.
Constructor admission reproduces the pinned original regex builder's 64 KiB
size limit, including suffix-map cache effects. [WAKE.md](WAKE.md) describes the
verified Unicode and compiler data.

Timestamps and durations are unsigned 64-bit nanoseconds. Each process, advance,
or start notification uses `max(stored_clock, supplied_timestamp)`. Timeouts lie
in `(0, 86400 seconds]`. Native deadline addition saturates at `UINT64_MAX`.
Equivalence with Rust `Duration` applies while the mathematical deadline fits
that native clock; Rust's wider duration domain remains outside this profile.
Tests separately exercise this documented native saturation behavior.

## Configuration and opaque state

`pc_full_start_required(config)` validates the entire configuration and returns
required state bytes or a low-word error. `pc_full_start_init(state, config)`
performs the same validation before any state write. Configuration starts with
a little-endian u64 strategy count. Each following record begins with five
little-endian u64 words:

| Word | Meaning |
| --- | --- |
| 0 | Kind: 1 VAD, 2 Transcription, 3 External, 4 MinWords, 5 WakePhrase |
| 1 | Flags: bit 0 interruptions, bit 1 use interim, bit 2 single activation |
| 2 | MinWords threshold |
| 3 | Wake timeout in nanoseconds |
| 4 | Wake phrase count; zero for other kinds |

Wake records continue with that many phrase records, each containing a
little-endian u64 UTF-8 byte length and raw phrase bytes. The next strategy
follows the last phrase. Trailing bytes, partial records, flags above 7,
unsupported kinds, nonzero ordinary phrase counts, malformed UTF-8, invalid
original Wake configurations, and oversized totals fail atomically.

Fields irrelevant to a kind are ignored. All kinds use interruptions;
Transcription and MinWords use interim; Wake uses single activation. MinWords
accepts zero through `UINT64_MAX` on this 64-bit profile. No implicit Wake
timeout or phrase is invented.

Required state bytes are:

`48 + 64 * strategy_count + sum(2080 + 3032 * gate_phrase_count)`.

The maximum is 331312 bytes for 64 one-phrase gates. The largest valid
configuration is 67080 bytes. `pc_full_start_init_default` needs 176 state bytes
and installs VAD followed by Transcription with interim and interruptions
enabled. An empty list uses 48 bytes and disables starts.

State owns no pointers or heap allocations. The caller serializes access and
keeps its allocated extent unchanged. Bytes beyond the initialized used extent
remain untouched. The first six little-endian u64 words are magic bytes
`HIFSTART`, current count, clock, fixed gate-payload start, used extent, and
reserved zero. Initial policy slots are 64-byte records:

| Offset | u64 field |
| --- | --- |
| 0 | Kind |
| 8 | Flags |
| 16 | Minimum word count |
| 24 | Wake arena offset; zero for ordinary kinds |
| 32 | Wake arena extent; zero for ordinary kinds |
| 40 | Reserved zero |
| 48 | Bot-speaking observation, zero or one |
| 56 | Reserved zero |

Gate payloads use the exact standalone `HIWAKE01` layout from [WAKE.md](WAKE.md)
and are dense in gate order. Inner clocks agree with the outer clock.
Validation checks header, capacities, fields, dense disjoint ranges, exact gate
extent, matching flags/clocks, total phrases, and standalone gate metadata,
token, and scalar invariants before public state operations.

Transcription removal compacts policy records while preserving other records
and gate payloads. Payload start and used extent do not shrink; reset/cleanup
do not restore removed entries. Unused slots and inactive storage are
unspecified. Treat state as opaque: validation does not authenticate deliberate
rewrites of otherwise valid policy data or re-parse original stored phrase
strings on every operation.

## Operations and results

Each borrowed range is a pointer followed by u64 byte length, at most 1 MiB.
Mutable ranges must be disjoint from every other nonempty range. The return is
a packed u64: ABI status in the high 32 bits, core result/error in the low 32.
Check ABI status first; the [shared ABI](README.md#calling-convention) defines
range and alias failures.

| Function | Arguments after state | Successful low result |
| --- | --- | --- |
| `pc_full_start_required` | No state; configuration `readbuf` only | Required bytes |
| `pc_full_start_init` | Configuration `readbuf` | 0 |
| `pc_full_start_init_default` | None | 0 |
| `pc_full_start_process` | Event u32, text `readbuf`, now u64, events `mutbuf` | Decision bits |
| `pc_full_start_advance` | Now u64, events `mutbuf` | 0 |
| `pc_full_start_notify_started` | Now u64 | 0 |
| `pc_full_start_notify_stopped` | None | 0 |
| `pc_full_start_reset` | None | 0 |
| `pc_full_start_cleanup` | None | 0 |
| `pc_full_start_remove_transcription` | None | 0 |
| `pc_full_start_resolves_proposals` | None | 1 if any External exists; otherwise 0 |
| `pc_full_start_deadline` | Output `mutbuf`, at least 16 bytes | 0 |
| `pc_full_start_phrase` | Strategy index u32, phrase index u32, output `mutbuf` | Original phrase bytes copied |

Events are 0 ordinary/no-op, 1 VAD started, 2 final transcription frame,
3 interim transcription frame, 4 already-announced user started, 5 proposed
user started, 6 bot started, 7 bot stopped, 8 UserSpeaking, 9 BotSpeaking.
Legacy and detailed variants map to the same event. The frame family determines
final versus interim; the original payload's `finalized` flag is not consulted.
Only events 2 and 3 validate UTF-8 text; others ignore descriptor contents.

Successful process bits are bit 0 start, bit 1 emit user-speaking frames, bit 2
request interruption, bit 3 reset aggregation. Bits 8..15 are one plus the
triggering strategy index, or zero without a start. Wake blocking and events
do not appear as extra decision bits.

Process and advance require at least 1568 event-output bytes. The first
little-endian u64 is count, followed by up to 65 three-u64 records:

| Word | Meaning |
| --- | --- |
| 0 | Kind: 1 Wake timeout, 2 Wake detected |
| 1 | Current zero-based strategy index |
| 2 | Zero-based phrase index for detection; zero for timeout |

This fits 64 timeouts followed by one detection. Unwritten event/output bytes
remain untouched. Fetch original phrase bytes with `pc_full_start_phrase`;
duplicate phrases retain first-configured matching priority. Removal changes
later strategy indices as in the original list.

The deadline query writes u64 presence (0/1) and the minimum active deadline
(zero if absent). Phrase queries append no NUL terminator. Invalid indices and
insufficient output capacity preserve output bytes.

Low-word errors with ABI status zero are `0x80000001` invalid state,
`0x80000002` invalid configuration/event/index, `0x80000003` insufficient output
or state capacity, and `0x80000004` invalid UTF-8. Rejected operations preserve
state, clock, and outputs. Process validates state, event capacity, event kind,
and transcription bytes before running expiry or policies.

## Preserved ordering and lifecycle

Process first advances all Wake gates and emits expired gates in ascending
strategy order. It then visits policies until one starts or an inactive gate
blocks the rest. A later gate can emit timeout before an earlier policy starts.
An active gate refreshes only when evaluation reaches it.

Inactive gates match final transcripts, filter punctuation using the original
Unicode predicates, retain their last 250 characters, and preserve phrase
priority and boundaries. Nonfinal events block without aggregation reset.
Failed final matches block and request reset. Active gates pass without a new
start. Ordinary gates refresh on final transcription, VAD start, UserSpeaking,
and BotSpeaking; single-activation deadlines stay fixed.

MinWords observes bot start/stop only if reached. It counts each accepted
hypothesis separately using Rust whitespace plus U+001C..U+001F. Its silent-bot
threshold is one; its speaking-bot threshold is configured, including zero.
Rejected hypotheses request aggregation reset and continue, so later starts can
coexist with reset. Transcription starts for any accepted frame, including
empty text. Adopted External starts disable speaking emission and interruption;
proposals use the configured interruption setting.

`notify_started` resets all MinWords bot observations and refreshes every active
ordinary gate at monotonic time. It does not poll expiry first: an overdue but
unpolled ordinary gate refreshes; a single gate keeps its old deadline.
`notify_stopped` preserves state. Reset/cleanup clear clocks, bot observations,
activity, and logical accumulation, retaining current configuration. Returning
a start proposal does not invoke the lifecycle notification.

## Original-Rust evidence and verification

The default `test_start_full_native.py` suite has 18 tests and zero skips.
It executes the native library against mandatory observations from the
unmodified original Rust start-strategy prefix:

- 55 configurations and 6013 ordered operation/state observations;
- 107 constructor cases covering all kinds/flags, global phrase limits,
  64000 bytes, timeout bounds, and regex-size edges;
- 114 serialized invalid configurations;
- atomic rejection, canaries, ABI ranges/aliases, UTF-8, state corruption,
  default/empty lists, ordering, removal, queries, independent instances,
  maximum event capacity, and native saturation checks.

Comparisons cover decisions, event order/indices, global clock, resolver,
minimum deadline, every policy's bot/gate state, and accumulated text.
Diagnostic triggering indices come from executing original ordered prefixes,
without reimplementing or editing a policy.

`build_start_full_oracle.py` invokes the frozen pinned dependency builder,
compiles the exact original prefix with frame/error shells and observation
accessors, and records source, Cargo lock, dependencies, commands, and artifact
hashes. `generate_start_full_golden.py` loads only that verified actual Rust
library. It never imports the HIA loader or executes HIA when recording.
Mandatory receipts bind observations to original inputs and recording tools;
missing or stale evidence fails ordinary CI. Expectations are independent of
the HIA implementation under test.

To rebuild and record actual-Rust evidence:

    python3 hia/tests/build_start_full_oracle.py --rustc /path/to/rustc --sources /path/to/checkouts --output /tmp/start-full-oracle --fetch
    python3 hia/tests/generate_start_full_golden.py --oracle /tmp/start-full-oracle/libstart_full_oracle.so

To run normal native qualification:

    PIPECAT_HEPTA_ROOT=/path/to/pinned/hepta python3 -m unittest discover -s hia/tests -p test_start_full_native.py -v

Set `PIPECAT_START_FULL_ORACLE` to the built library to add live actual-Rust
comparisons to the same mandatory tests. This does not replace golden checks,
change the test count, or enable a skip when absent.
