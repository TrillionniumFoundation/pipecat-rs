# Native WakePhrase gate

`wake.hia` implements the synchronous `WakePhrase` start-policy state machine from
`rust/crates/pipecat-turns/src/strategies.rs`. Its policy, UTF-8 decoding, Unicode
classification, simple case folding, bounded text accumulation, phrase matching,
and configuration admission execute in HIA machine code. Production builds do not
link Rust, a host regex library, Python, or a callback-based policy implementation.

This module represents one gate with 1–64 ordered phrases. It does not yet compose
multiple WakePhrase gates with the four-policy ordered list in `start.hia`; that
list continues to reject WakePhrase records. It does not implement the asynchronous
frame processor, event callbacks, timers, or the full application runtime. The caller
supplies events and monotonically measured nanosecond timestamps, consumes emitted
decisions, and schedules the next deadline.

## Behavioral contract

Construction accepts 1–64 phrases, each nonblank and at most 250 Unicode scalar
values, retaining the original spelling for detection events. The source's
whitespace predicate consists of Rust Unicode White_Space plus U+001C–U+001F.
Timeout must be greater than zero and at most 86,400 seconds. Every raw UTF-8
phrase fits within 1,000 bytes, so the original combined 64,000-byte limit follows
from these same bounds.

An inactive gate blocks subsequent start policies. Final transcription frame types
contribute text, including empty text; interim transcriptions do not. Punctuation
and symbols are removed unless they are a Unicode Letter, Number, underscore, or
accepted whitespace. The gate inserts a space between final frames and keeps the
last 250 Unicode scalar values. This reproduces the source's character limit,
including its treatment of split phrases and long frames.

The matching grammar is the source's escaped, case-insensitive phrase grammar:
leading and trailing phrase whitespace is removed, inter-word whitespace becomes
zero or more whitespace characters, and every other phrase character is literal.
The first configured matching phrase wins. Candidate starts and ends use the
source's changes between word and nonword characters; its word predicate is
Letter-or-Number-or-underscore, not a general regex word-boundary class.

Simple case folding uses the pinned regex-syntax Unicode 16.0.0 data. The source's
Turkic I override maps U+0130 and U+0131 to ASCII i before matching. The stored
accumulation retains other original codepoints so case equivalence does not alter
word-boundary classification. This matters for the Greek iota class, which includes
a combining mark and letters.

Detection clears the accumulation, arms the deadline, emits the original phrase,
and proposes a user-turn start with speaking frames enabled and the configured
interruption flag. Failed final-frame detection requests aggregation reset and
blocks later policies. An active gate passes events through to later policies and
never proposes another start itself.

Ordinary activation refreshes its deadline on final transcription frames,
VAD-start, UserSpeaking, and BotSpeaking. Bot-start, bot-stop, and interim frames
do not refresh it. Single activation never refreshes. A user-turn-started
notification refreshes an active ordinary gate even if its old deadline has elapsed
but has not yet been advanced, matching the original notification ordering.
User-turn-stopped is a no-op.

Advance emits timeout once, clears activity and accumulated text, and leaves phrase
configuration intact. Processing advances first, so a single frame may emit timeout
and then a fresh detection; consumers deliver timeout before detection.
Reset and cleanup semantics reset the clock, activity, and accumulation while
preserving configuration.

## Exact regex-size admission

The original constructor applies a 65,536-byte size limit to its compiled regular
expression. Character count alone is insufficient: a short-looking phrase with
many whitespace-separated words can exceed the limit.

For the pinned 64-bit regex 1.13.1 / regex-automata 0.4.18 implementation, the
forward NFA builder starts at 160 bytes and its reverse builder starts at 176 bytes.
Without cache eviction, an inter-word whitespace repetition adds 464 forward
bytes and 720 reverse bytes. The generated literal cost tree models every
simple-fold equivalence class using 32-byte states, 8-byte sparse transitions,
and 4-byte union edges. Unchanged literals cost 32 bytes per UTF-8 byte.

The source compiler's bounded suffix cache can evict a reusable state when its
64-bit FNV hashes collide. Consequently the actual size also depends on the
current global state number and on reverse compilation order. The generator
reproduces that cache for every simple-fold class at each reachable starting
state, 3 through 2047. Its factored correction tables include 1,669 literal-class
positions and 58 whitespace-class positions with extra states. The native
initializer traverses the phrase backwards, updates both the state count and
memory count, and applies each exact correction before checking 65,536 bytes.
There is no scratch-buffer argument or runtime host-regex dependency.

For every class, the generator checks that its completely unshared forward-trie
upper bound is no greater than its reverse minimum. Whitespace and fixed overhead
obey the same relation. Thus exact reverse accounting is sufficient for admission
of this escaped-phrase grammar, even when the forward cache also evicts states.
A new class cannot start beyond the finite correction table while remaining
admitted: 2048 32-byte states already consume the entire cap before the pending
look and match states are included.

The native initializer applies this check before writing state. For example,
`"界" + ("a " * 81 + "a" * 6)[1:]` lands exactly on 65,536 bytes and is admitted.
Prepending `!` adds 32 bytes after the reverse traversal and is rejected. The
similar `"a " * 81 + "a" * 7` phrase would appear to fit if cache eviction were
ignored, but the original compiler and the native initializer both reject it.

This admission profile is tied to the pinned 64-bit source and its default regex
feature closure. It is not a claim that arbitrary regex syntax or future compiler
versions share this cost model.

## C ABI

Borrowed entries use the shared guarded ABI in `hia/tools/build.py`. Each buffer
is a pointer/length pair, mutable buffers must not overlap any other nonempty
range, and each individual range is limited to 1 MiB. The external return value
is a `uint64_t`: high 32 bits contain the common ABI status, low 32 bits contain
the policy result below.

| Entry | Additional arguments | Result |
|---|---|---|
| `pc_wake_init(state, phrases, timeout, single, interruptions)` | timeout: u64 ns; flags: bool | 0 |
| `pc_wake_process(state, event, text, now)` | event: u32; now: u64 ns | Decision bits |
| `pc_wake_advance(state, now)` | now: u64 ns | 0 or timeout bit |
| `pc_wake_notify_started(state, now)` | now: u64 ns | 0 |
| `pc_wake_notify_stopped(state)` | none | 0 |
| `pc_wake_reset(state)` | none | 0 |
| `pc_wake_deadline(state, output)` | output capacity at least 16 bytes | 0 |
| `pc_wake_phrase(state, index, output)` | zero-based index | Original UTF-8 byte count |

The initializer input is an exact little-endian sequence: u64 phrase count,
followed by a u64 byte length and the UTF-8 bytes for each phrase. Trailing bytes
are rejected. `pc_wake_phrase` copies only the returned byte count and leaves
unused output bytes unchanged. `pc_wake_deadline` writes two u64 words:
presence (0 or 1), then deadline or zero.

| Input event | Meaning |
|---:|---|
| 0 | Ordinary frame |
| 1 | VAD user started |
| 2 | Final transcription frame type |
| 3 | Interim transcription |
| 4 | User started |
| 5 | Proposed user started |
| 6 | Bot started |
| 7 | Bot stopped |
| 8 | UserSpeaking |
| 9 | BotSpeaking |

Event 2 includes plain and detailed final transcription variants; the detailed
payload's separate finalization flag does not change the source strategy's
frame-type dispatch. Only event 2 consumes and validates the text buffer.

| Result field | Meaning |
|---:|---|
| Bit 0 / 1 | Propose start |
| Bit 1 / 2 | Enable user-speaking frames |
| Bit 2 / 4 | Enable interruptions |
| Bit 3 / 8 | Reset aggregation |
| Bit 4 / 16 | Block the rest of the ordered start chain |
| Bit 5 / 32 | Wake phrase detected |
| Bit 6 / 64 | Wake phrase timeout |
| Bits 8–15 | One-based configured phrase index when detected |

Core errors are `0x80000001` invalid state, `0x80000002` invalid argument or
configuration, `0x80000003` insufficient capacity, and `0x80000004` malformed
UTF-8. Rejected calls leave state and output unchanged.

The scalar helpers `pc_wake_word_char`, `pc_wake_simple_fold`, and
`pc_wake_literal_cost` are also exported. The literal-cost helper takes a valid
Unicode scalar and reports its reverse-NFA contribution before cache eviction;
it excludes phrase overhead and whitespace separators. The generated page,
profile, bitmap, and correction helpers are scalar exports used by the policy
and qualification tests, rather than additional state-machine entry points.

## State and bounded clock

State storage requires `2080 + 3032 * phrase_count` bytes; the maximum is
196,128 bytes. Buffers may be unaligned. Additional caller-provided bytes are left
unchanged. The state starts with the versioned magic `HIWAKE01`, an 80-byte header,
a 250-element u64 codepoint ring, and fixed-size phrase records retaining both
original UTF-8 and normalized tokens. Callers must treat this state as opaque and
exclusive to one operation at a time.

Every operation that accepts a timestamp clamps it upward to the previous
timestamp. Deadline addition saturates at u64::MAX. This is the explicit finite
nanosecond ABI profile; the source's full `std::time::Duration` range and real
asynchronous scheduling are outside this module. Exact source-clock comparison
applies where the represented deadline fits in u64.

## Reproducibility and qualification

`generate_wake_unicode.py` generates `wake_unicode.hia` from the committed,
SHA-pinned Unicode data in `data/unicode16.json`; the compiler-cost source identity,
64-bit layout, and FNV cache parameters are in `data/regex_size_profile.json`.
The word-page masks and fold trees cover the full pinned Unicode range. The
included MIT and Unicode licenses
cover the imported data. Run its `--check` mode to verify byte-for-byte regeneration.

`test_wake_native.py` builds and loads the actual HIA shared object. It checks
original examples, Unicode boundary quirks, optional separators, phrase priority,
cross-frame accumulation, capacity and ABI rejection, mutation atomicity, deadline
ordering, keepalive, single activation, and independently modeled event sequences.

The test-only `build_wake_oracle.py` compiles the unchanged start-strategy
prefix from the original Rust file with Cargo.lock-matching release sources.
`wake_oracle.rs` supplies only frame/type shells and C accessors around that
original policy; production modules do not link it. Build receipts pin source,
adapter, toolchain, features, commands, and artifact hashes.

The default tests require committed observations recorded from that actual Rust
oracle by `hia/tests/generate_wake_golden.py`. The observation receipt binds the
original Rust source, Cargo.lock, adapter, Unicode/compiler data, case-enumeration
author, recording script, and observation bytes by SHA-256. The recorder loads
only the original Rust library; it does not build or execute HIA. All 1,114,112
Unicode codepoints are represented by 272 block digests over little-endian
`(word-category, folded-codepoint)` pairs. Other records retain 1,464 literal
costs, all 1,669 positive literal-cache corrections, 58 whitespace corrections,
3,600 original event/state transitions, and 204 mixed construction decisions.

Every default test executes native HIA and compares against these mandatory
original observations. Missing or stale evidence fails the suite. Every omitted
reachable cache-table position is also checked as a zero correction. Setting
`PIPECAT_WAKE_ORACLE` additionally repeats the live Rust comparisons against both
native HIA and the committed observations. `wake_support.hia` carries only the seven required native
byte, integer, whitespace, and UTF-8 helpers; existing default-controller and
four-policy ordered-start modules remain independent.

Run the native qualification with a configured compiler:

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/hia-toolchain \
python3 -m unittest discover -s hia/tests -p test_wake_native.py -v
```

Build the optional original-source oracle from clean pinned checkouts, or add
`--fetch` to obtain the specific release commits into an empty source directory:

```sh
python3 hia/tests/build_wake_oracle.py \
  --rustc /absolute/path/to/rustc \
  --sources /absolute/path/to/oracle-sources \
  --output /absolute/path/to/new-wake-oracle

PIPECAT_HEPTA_ROOT=/absolute/path/to/hia-toolchain \
PIPECAT_WAKE_ORACLE=/absolute/path/to/new-wake-oracle/libwake_oracle.so \
python3 -m unittest discover -s hia/tests -p test_wake_native.py -v
```

To reproduce the mandatory observations after an intentional original-source or
oracle change, use the verified Rust oracle without invoking HIA:

```sh
python3 hia/tests/generate_wake_golden.py \
  --oracle /absolute/path/to/new-wake-oracle/libwake_oracle.so
```

Both the default and live-oracle qualification runs contain 19 tests with no
skips. CI does not require a Rust installation or network access to perform all
mandatory native comparisons.
