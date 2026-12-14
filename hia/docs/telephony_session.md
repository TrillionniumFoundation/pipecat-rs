# Native telephony session ownership

`protocol/telephony_session.hia` implements the synchronous state and sequence
rules of `TelephonySession::accept` in the unchanged reference
[`telephony.rs`](../../rust/crates/pipecat-protocol/src/telephony.rs). It accepts a
validated event tag and optional sequence number. Its transitions and all state
access execute as directly emitted HIA machine code.

The caller first performs the provider's wire parsing, stream-ID validation,
audio decoding and message-size checks, then calls this owner. The [native wire parser](telephony_parse.md) and
[atomic receive composition](telephony_receive.md) now provide those synchronous
boundaries. Network integration remains separate migration work. The Rust parser
used by the optional differential suite is test-only reference code.

## Calling and state contract

Each buffer is a pointer/u64-length pair using the common guarded ABI. The
external u64 return has ABI status in its high word and the result below in its
low word. Check the high word first. Live allocation validity and exclusive
access are caller obligations; numeric guards check null/extent/overflow and
mutable overlap. Unaligned storage is supported, and each buffer is at most
1 MiB.

| Entry | Arguments after state | Successful result |
| --- | --- | --- |
| `pc_telephony_session_init` | provider u32, policy u32 | 0 |
| `pc_telephony_session_step` | event u32, sequence-present u32, sequence u64 | New stream-state tag |
| `pc_telephony_session_snapshot` | output mutbuf | 0 |

Allocate at least 48 bytes for the state. The first eight bytes are `HITEL001`,
followed by five little-endian u64 fields: provider, normalized sequence policy,
stream state, sequence presence and last sequence. Presence must be 0 or 1;
absence has a zero value and presence has a positive value. The snapshot copies
these five fields into 40 output bytes. Extra state and output bytes are
preserved. Callers retain opaque state between operations.

Provider tags are 0 Twilio, 1 Plivo, 2 Telnyx, 3 Vonage and 4 Exotel. Policies
are 0 unchecked, 1 monotonic and 2 provider default. Initialization normalizes
the default to monotonic for Twilio/Plivo and unchecked for the other providers,
matching the reference. In particular, the Telnyx default permits reordered
media and asynchronous DTMF sequence numbers.

Stream-state tags are 0 New, 1 Connected, 2 Started and 3 Stopped.

| Event | Tag | Transition or condition |
| --- | --- | --- |
| Connected | 0 | New to Connected |
| Start | 1 | New or Connected to Started |
| Media | 2 | Requires Started; Vonage Connected also advances to Started |
| DTMF | 3 | Requires Started |
| Mark | 4 | Requires Started |
| Stop | 5 | Started to Stopped |
| Cleared | 6 | Preserves state |
| Notify | 7 | Preserves state |
| Error | 8 | Preserves state |
| Unknown | 9 | Preserves state |

All events are rejected once stopped. A present sequence must be positive; an
absent sequence ignores the numeric argument. In monotonic mode a present
sequence must exceed the last accepted sequence. Missing sequences leave the
last value intact. Unchecked mode accepts a lower or repeated sequence and
records it after an otherwise valid event.

State and sequence update together only after every check succeeds. The check
order is state representation, argument validity, stopped state, monotonic
sequence, then event transition. This preserves the reference's stopped and
sequence error precedence after wire parsing. Initialization validates provider
and policy before checking state capacity. A zero sequence is rejected at this
typed boundary because the original wire parser rejects it before `accept`.

## Core errors

| Low word | Meaning |
| --- | --- |
| `0x80000001` | Invalid or undersized existing state |
| `0x80000002` | Invalid provider, policy, event or sequence argument |
| `0x80000003` | Insufficient initialization or snapshot capacity |
| `0x80000004` | Message after stop |
| `0x80000005` | Non-increasing sequence in monotonic mode |
| `0x80000006` | Duplicate connected |
| `0x80000007` | Duplicate start |
| `0x80000008` | Media/control before start |
| `0x80000009` | Stop before start |

Every rejected operation preserves state and output byte-for-byte. Initialization
may deliberately replace an existing state; no other entry resets a session.

## Qualification

The eight default tests run without skips and exercise 21,103 native state
operations. They cover all provider/policy/state/event combinations with missing,
zero, lower, equal, higher and maximum u64 sequences; 10,000 deterministic model
operations; terminal states; malformed state; capacities; alignment; canaries;
and the shared ABI guards. A field-based Python transition model supplies an
independent representation of the source contract.

The same suite optionally makes 3,750 calls to the unchanged Rust
`TelephonySession::accept`. Fixtures pass through its actual five-provider wire
parser, whose event tag and sequence are compared before native acceptance. The
test compares every accepted/rejected result and complete state snapshot. This
additional run does not substitute the Python model for the original execution.

`build_telephony_oracle.py` copies unchanged `telephony.rs`, `rtvi.rs` and
`g711.rs`; extracts the original DTMF, wire-message and PCM-decoder definitions;
and supplies only dependency/error plumbing and a C access boundary. It checks
the resolved dependency versions, source identifiers and checksums against the
original Cargo.lock. Before loading an oracle, the suite verifies the library
hash and every copied input hash against the current repository.

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned-hepta \
python3 -B hia/tests/test_telephony_session_native.py \
  --build-original-oracle /tmp/new-telephony-oracle \
  --cargo /absolute/path/to/cargo --rustc /absolute/path/to/rustc \
  --report /tmp/telephony-session-report.json
```

Omit the oracle options for the mandatory native/model suite, or use
`--oracle-library` to repeat the live comparisons with a verified existing build.
The test report explicitly records whether the original oracle ran. These tests
qualify session ownership; full provider wire-codec and network acceptance are
tracked separately in `hia/migration.json`.
