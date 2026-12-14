# Native ordered start strategies

`start.hia` implements an ordered list of the VAD, Transcription, External,
and MinWords strategies in
[`strategies.rs`](../../rust/crates/pipecat-turns/src/strategies.rs).
Lists contain zero through 64 entries. The default list is VAD followed by
Transcription with interim hypotheses enabled. An explicitly empty list never
starts a turn. All four strategies support the original per-strategy
interruption setting.

This is the complete four-kind profile, including list ordering and lifecycle
state. WakePhrase is not supported by this module and its kind is rejected at
initialization; Unicode regex case folding, filtered 250-character accumulation,
phrase events, and wake keepalive timers remain separate work. The custom
start/stop/controller orchestration and aggregation reset action also require
integration by the owner. The returned reset flag represents a decision; this
module does not edit a conversation context.

The module explicitly depends on `turns/controller` for its native strict UTF-8
validator and little-endian word accessors. The build driver composes those
HIA function bodies and records all dependency hashes. No Python or Rust callback
implements a strategy during native execution.

## Configuration and state

`pc_start_init(state: mutbuf, config: readbuf)` accepts a configuration made of
24-byte records, each containing three little-endian u64 words:

| Word | Meaning |
| --- | --- |
| 0 | Kind: 1 VAD, 2 Transcription, 3 External, 4 MinWords |
| 1 | Flags: 1 enable-interruptions, 2 use-interim |
| 2 | Minimum word count for MinWords |

The use-interim bit is relevant only to Transcription and MinWords. The minimum
word count is relevant only to MinWords; zero through `UINT64_MAX` are accepted.
Other flag bits, unsupported kinds, partial records, and more than 64 records
are rejected before any state write. Allocate at least `32 + 32 * count` state
bytes. `pc_start_init_default` requires 96 bytes and installs the default list.

State begins with four little-endian u64 words: magic bytes `HIASTART`, entry
count, current monotonic nanoseconds, and a reserved zero word. Each following
32-byte record contains kind, flags, minimum word count, and bot-speaking as a
zero/one word. The clock uses `max(previous, supplied)` and can reach
`UINT64_MAX`. State contains no pointer or owned allocation. Bytes outside the
initialized state extent remain untouched.

The [borrowed-buffer ABI](README.md#calling-convention) applies: pointers are
followed by u64 lengths, every range is at most 1 MiB, mutable ranges are
disjoint from all other nonempty ranges, and unaligned buffers are accepted.
The caller serializes access to the state. The high return word is the ABI
status and must be checked before the low result word.

## Operations and decisions

| Function | Arguments after state | Successful low word |
| --- | --- | --- |
| `pc_start_init` | Configuration `readbuf` | 0 |
| `pc_start_init_default` | None | 0 |
| `pc_start_process` | `event: u32`, text `readbuf`, `now: u64` | Decision bits |
| `pc_start_advance` | `now: u64` | 0; update monotonic time |
| `pc_start_notify_started` | `now: u64` | 0; reset bot observations |
| `pc_start_notify_stopped` | None | 0; retain policy state |
| `pc_start_reset` | None | 0; clear bot observations and clock |
| `pc_start_remove_transcription` | None | 0; remove only Transcription entries |
| `pc_start_resolves_proposals` | None | 1 if an External entry exists, otherwise 0 |

Removing Transcription entries preserves the order, configuration, and bot
observations of other entries. It updates the count and leaves unused trailing
record bytes unspecified. Reset and cleanup retain the current list, so entries
removed for realtime mode do not return. The four supported strategies have no
timer deadlines or wake events.

Input events are 0 ordinary/no-op, 1 VAD started, 2 final transcription frame,
3 interim transcription frame, 4 already-announced user started,
5 proposed user started, 6 bot started, and 7 bot stopped. Legacy and detailed
frame variants map to the same event. A final transcription frame can carry
either original `finalized` value; the start policy does not inspect that flag.
Only events 2 and 3 validate and count the UTF-8 text payload.

The successful result uses bit 0 for a start decision, bit 1 for emitting a
user-speaking frame, bit 2 for requesting interruption, and bit 3 for resetting
aggregation. Bits 8–15 contain one plus the triggering strategy's index; they
are zero if no strategy starts. The first trigger ends evaluation of the list.
An adopted real external start disables both speaking emission and interruption.
The owner applies any global interruption policy after this per-strategy result.

The original distinctions between the policies are preserved:

- Transcription starts for every accepted final/interim frame, including empty
  or whitespace-only text. The default controller's implicit start logic has a
  separate nonblank check; explicit Transcription strategies do not have it.
- MinWords counts each hypothesis separately and never accumulates rejected
  fragments. When the bot is silent its threshold is one word, regardless of
  the configured threshold. When the bot is speaking the configured threshold
  applies, including zero.
- Rejected MinWords hypotheses set reset-aggregation and continue evaluating
  later strategies. A later start therefore can coexist with the reset flag.
- A bot stop clears the bot observation. A user turn stop preserves it. The
  owner must call `notify_started` when a turn actually starts; merely returning
  a start proposal does not invoke that lifecycle notification.

Words are nonempty segments separated by Rust Unicode White_Space plus
U+001C–U+001F, exactly as the original strategy's `whitespace` helper specifies.
Punctuation, underscores, emoji, and combining marks are ordinary word content
for this policy. The standalone borrowed `pc_start_word_count(text: readbuf)`
returns the word count or `0xffffffff` for invalid UTF-8. It validates the whole
input before decoding and counting. The scalar helper
`pc_start_whitespace(cp: u64) -> bool` tests that separator set.

With ABI status zero, low-word errors are `0x80000001` for invalid state,
`0x80000002` for invalid configuration/event, `0x80000003` for insufficient
initialization capacity, and `0x80000004` for invalid transcription UTF-8.
Failures leave state unchanged, including its clock. Validation checks state
capacity, magic, bounded count, reserved zero, all entry kinds/flags, and each
bot observation before any public state operation.

## Native verification

`hia/tests/test_turn_start_native.py` executes the compiled native object. It
replays all six non-wake start cases from the repository's original
`user_strategies.json` fixture. Those fixtures are source-mapped assertions;
they are not represented as an executed upstream Python oracle.

Further tests cover default and empty lists, first-trigger ordering, adopted
boundaries, empty transcripts, MinWords fallback/reset interaction, zero and
maximum thresholds, turn-start versus turn-stop notifications, realtime-list
compaction, 64 entries, Unicode separators, invalid UTF-8, invalid state and
configuration, ABI alias/null/extent errors, unaligned buffers, and canaries.
One hundred deterministic hundred-operation traces compare decisions and every
meaningful state field with a separate Python field model. These checks verify
the four-kind synchronous profile and do not claim WakePhrase or async pipeline
equivalence.
