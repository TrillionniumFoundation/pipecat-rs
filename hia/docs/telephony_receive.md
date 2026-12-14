# Native telephony receive ownership

`protocol/telephony_receive.hia` composes the native
[wire parser](telephony_parse.md) and [session state owner](telephony_session.md)
into one synchronous receive operation. It follows the unchanged
`TelephonySession::accept` order: parse the entire packet, reject a stopped
session, enforce sequence policy, validate the event transition, then commit
state and last sequence together.

The configured provider, rate, encoding, byte limit and stream identifier are
bound at initialization. The stream identifier is copied into private HIA-owned
state. The caller supplies matching identifier bytes on each receive so the
parser can use an ordinary borrowed descriptor; the owner compares them byte
for byte with the retained copy. No pointer is fabricated for a slice within
state. Vonage has no configured identifier and ignores these bytes.

A successful receive publishes the complete 256-byte borrowed event record
and returns the new stream state. Every rejection preserves both the session
state and final output. Parser scratch may change. The production call graph
contains direct HIA functions only; Python/Rust appear only in qualification.

## State and API

```text
pc_telephony_receive_state_bytes(provider: u32, id_length: u64) -> u64

pc_telephony_receive_init(state: mutbuf, provider: u32, policy: u32,
                          configured_id: readbuf, rate: u32,
                          encoding: u32, limit: u64) -> u32

pc_telephony_receive_accept(state: mutbuf, configured_id: readbuf,
                            wire: readbuf, binary: u32,
                            work: mutbuf, fields: mutbuf,
                            parsed: mutbuf, output: mutbuf) -> u32

pc_telephony_receive_snapshot(state: readbuf, output: mutbuf) -> u32
```

Provider, encoding and sequence-policy IDs follow the two dependency modules.
Policy 2 selects the provider default: monotonic for Twilio/Plivo and unchecked
for Telnyx/Vonage/Exotel. Checked and unchecked policies both retain each last
accepted sequence; missing sequences retain the previous value.

Required state size is 96 bytes for Vonage and `96 + id_length` otherwise.
The latter accepts identifier lengths 1 through 1,048,480. The size query
returns zero for invalid providers or inadmissible lengths. It deliberately
ignores identifier length for Vonage. Initialization validates configuration and
policy before capacity and performs no partial write on rejection.

| State bytes | Meaning |
|---|---|
| 0–47 | Original native session header, provider, normalized policy, stream state and last-sequence fields |
| 48–55 | Magic `HIRECV01` |
| 56–79 | u64 configured rate, encoding and message-byte limit |
| 80–87 | u64 retained identifier length |
| 88–95 | Reserved zero |
| 96 onward | Exact retained UTF-8 identifier bytes, absent for Vonage |

Treat state as private and serialize calls. Do not mix standalone session
mutations into this owner. Header checking does not authenticate arbitrary
caller edits. Initialization may deliberately replace an existing owner with a
new session, matching explicit construction/reset; ordinary receives never
replace configuration. Bytes beyond the required initialized extent are
preserved, including when a shorter replacement needs less storage.

For JSON, `work` needs `max(wire length, 32)` bytes; Vonage binary can use
zero work bytes. `fields` and `parsed` each require 256 bytes. They are scratch:
the parser uses fields while checking the schema, then publishes its validated
record into parsed. The receive owner makes the final state decision before
copying that record into output. Each successful call writes only the first
256 output bytes. Fields and parsed tails are preserved.

The final output requires at least 256 bytes. This capacity check follows
successful parsing and precedes session mutation. Within sufficient resource
bounds, parser errors therefore precede stopped/sequence/transition errors
exactly as in the original. Resource refusals have their own explicit native
contract because the Rust owned-return API has no borrowed output capacity.

Snapshot writes exactly nine little-endian u64 words: provider, normalized
policy, stream state, sequence presence, last sequence or zero, sample rate,
encoding, byte limit and retained identifier length. It requires 72 output
bytes and changes no state.

## Results and ownership

Borrowed exports return a packed u64: check the high 32-bit ABI status before
the low result. The scalar size query returns its u64 size directly. Every
borrowed range is at most 1 MiB, must be live for the call, and must meet the
common mutable non-overlap rules. Pointer guards cannot prove allocation
provenance.

Initialization and snapshot return zero on success. Receive returns New 0,
Connected 1, Started 2 or Stopped 3. Error families keep parser, session and
owner-resource refusals distinguishable:

| Low result | Meaning |
|---|---|
| 0x81000000 plus n | Parser/configuration category n, documented in telephony_parse.md |
| 0x82000000 plus n | Session category n, documented in telephony_session.md |
| 0x83000001 | Invalid, undersized or inconsistent private receive state |
| 0x83000002 | Insufficient owner initialization, final output or snapshot capacity |
| 0x83000003 | Supplied configuration identifier differs from the retained identifier |

Examples: malformed JSON is 0x81000008; message after stop is 0x82000004;
non-increasing monotonic sequence is 0x82000005. A malformed packet after stop
still returns its parser error. Rejected packets never consume a sequence.
A successful unknown event preserves stream state but can advance the accepted
sequence, as in the original.

All successful output spans refer to the caller's original immutable wire
bytes. Session state owns its configuration, not those event payload bytes.
A pipeline must retain or copy that wire allocation before storing an event
past the call. This module does not claim a heap-owned Frame, networking,
asynchronous receive loop, resampling or device integration.

## Qualification

Six mandatory tests exercise complete receive calls, snapshots and state
ownership. They reuse the parser's source-bound corpus of **5349 actual original
Rust parse results**, then independently apply session transition rules.
Ordered transcripts and 5040 randomized receive attempts cover all configured
providers and all three sequence-policy selections.

The same suite has been executed against the unchanged original
`TelephonySession::accept`: **10,813 native receive attempts and 10,813 actual
original accept calls matched**, including every state snapshot and every
successfully reconstructed typed event. Original errors remain categorized by
their real enum variants. The bridge does not reimplement session transitions.

Additional controls check frozen configuration, parser-before-state precedence,
short scratch and output capacities, explicit reinitialization, full 1 MiB
state storage, retained-identifier limits, private-state validation, canaries and
foreign-pointer guards. All six tests pass without a live Rust toolchain; that
mode still consumes the mandatory original parse corpus and checks the
independent session model.

```sh
PIPECAT_HEPTA_ROOT=/path/to/pinned/Hepta \
  python3 -B hia/tests/test_telephony_receive_native.py -v
```

For live original comparison, use `build_telephony_oracle.build` with
`bridge='hia/tests/telephony_receive_oracle.rs'` and set
`PIPECAT_TELEPHONY_RECEIVE_ORACLE` to its library. The loader verifies the
library and every copied/extracted original source plus Cargo.lock.
`PIPECAT_TELEPHONY_RECEIVE_REPORT` optionally records invocation counts.
No native test is skipped when the optional live oracle is absent.

