# Native telephony clear and mark messages

`protocol/telephony_control.hia` implements the outgoing `TelephonyCodec::clear`
and `TelephonyCodec::mark` contracts from
[the original telephony source](../../rust/crates/pipecat-protocol/src/telephony.rs).
Provider selection, validation, exact JSON length, UTF-8 admission, escaping and
serialization execute as HIA machine code. The module composes the existing
source-bound JSON string implementation; it has no host serialization callback.

## API

Both entries take the following arguments, in order:

1. Provider u32: 0 Twilio, 1 Plivo, 2 Telnyx, 3 Vonage, 4 Exotel.
2. Stream ID readbuf.
3. Configured sample rate u32.
4. Configured send encoding u32: 0 PCMU, 1 PCMA, 2 PCM16 little-endian.
5. Maximum wire-message length u64.
6. Operation u32: 0 clear, 1 mark.
7. Mark name readbuf.

`pc_telephony_control_len` returns the exact successful UTF-8 wire length.
`pc_telephony_control_encode` adds an output mutbuf and returns the number of
bytes written. It preserves every unused output byte. Length measurement includes
quotes, escape expansion, punctuation and provider-specific field names.

Configuration matches the original constructors. Twilio and Plivo require
8000 Hz and PCMU. Telnyx requires 8000 Hz and either PCMU or PCMA. Vonage and
Exotel require a positive rate and PCM16 little-endian. All providers except
Vonage require a nonempty valid UTF-8 stream ID. Whitespace-only IDs are valid.
Vonage ignores the stream buffer contents because its constructor has no ID.

Mark requires a nonempty valid UTF-8 name. Clear ignores the name. Exotel rejects
mark after name validation, matching the original API. The control operation does
not consult session lifecycle state; that is also true of the reference codec.

## Wire forms

The output exactly matches compact default serde_json serialization, including
lexically sorted object keys and unchanged non-ASCII UTF-8.

| Provider | Clear fields | Mark fields |
| --- | --- | --- |
| Twilio | event=clear, streamSid | event=mark, mark.name, streamSid |
| Plivo | event=clearAudio, streamId | event=checkpoint, name, streamId |
| Telnyx | event=clear | event=mark, mark.name |
| Vonage | action=clear | action=notify, payload.name |
| Exotel | event=clear, stream_sid | Unsupported |

Telnyx's configured stream ID is validated but is absent from these outgoing
messages. Vonage uses an action field. Mark names preserve their complete Unicode
spelling; control bytes use the original short escapes or lower-case hexadecimal
Unicode escapes. Quotes and backslashes are escaped, while slash is unchanged.

## Errors, capacities and ownership

The common borrowed ABI turns each buffer into a pointer/u64-length pair.
Its external u64 return has guard status in the upper 32 bits and the result
above in the lower 32 bits. Inspect guard status first. Guard values are
1 excessive extent, 2 null nonempty range, 3 pointer-plus-length overflow and
4 mutable overlap.

| Low word | Meaning |
| --- | --- |
| 0x80000001 | Invalid configuration, operation, or empty mark name |
| 0x80000005 | Serialized message exceeds the configured wire limit |
| 0x80000006 | Caller output capacity is insufficient |
| 0x80000007 | Unsupported Exotel mark |
| 0x80000008 | Malformed UTF-8 in a consumed stream ID or mark name |

Validation, message-limit checking and full capacity checking finish before any
output byte changes. Rejected calls preserve all buffers byte-for-byte.
Error categories preserve constructor/operation/semantic/limit/capacity ordering;
the API does not reproduce original error strings.

Each input and output extent is at most 1 MiB. A configured larger wire limit
does not enlarge that ABI ceiling. Measurement can report more than 1 MiB after
JSON escape expansion; encoding then reports insufficient output capacity.
Readonly stream and name ranges may overlap. The mutable output must be disjoint
from both. Unaligned buffers are supported. Callers supply live allocations and
serialize access to shared mutable storage.

## Qualification

The seven default tests run without skips. They execute 4,682 measured native
length/encode calls, plus direct alignment and ABI probes, against an independent
Python construction of the expected provider objects and compact JSON bytes.
They cover all provider/encoding profiles, Unicode and all ASCII control bytes,
every output capacity for representative messages, exact wire limits, maximum
extent and escape expansion, malformed UTF-8, ignored arguments, 1,500
deterministic cases, readonly aliasing and mutation atomicity.

The optional live run additionally compares 2,341 messages with the unchanged
original Rust clear/mark methods, including exact output bytes and refusal
results. The reference builder copies the original telephony, RTVI and G.711
sources and locks all dependency identities/checksums to Cargo.lock. Its separate
C bridge supplies configuration adaptation and a bounded output sink. The suite
checks original input hashes and the built library hash before loading it.

```sh
PIPECAT_HEPTA_ROOT=/absolute/path/to/pinned-hepta \
python3 -B hia/tests/test_telephony_control_native.py \
  --build-original-oracle /tmp/new-control-oracle \
  --cargo /absolute/path/to/cargo --rustc /absolute/path/to/rustc \
  --report /tmp/control-report.json
```

Omit the oracle options for the default native suite. An existing verified
reference can be selected with `--oracle-library`.
Reports record whether live original execution ran.

Audio-message sending, full incoming telephony schemas, generic transport-message
serialization, network I/O and asynchronous ownership are separate migration
work. This module establishes the complete clear/mark message boundary.
