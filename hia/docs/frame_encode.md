# Native Pipecat protobuf frame encoding

`protocol/frame_encode.hia` composes the existing HIA protobuf, UTF-8 and JSON
modules into a closed native program. All five protobuf variants have concrete
encoders. No Rust serializer, Python callback or external codec runs inside an
encoding call.

| Entry | Ordered parameters before the final mutable output buffer |
| --- | --- |
| `pc_frame_text_encode` | `id:u64, name:readbuf, text:readbuf` |
| `pc_frame_audio_encode` | `id:u64, name:readbuf, pcm:readbuf, rate:u32, channels:u32, has_pts:bool, pts:u64` |
| `pc_frame_transcription_encode` | `id:u64, name:readbuf, text:readbuf, user_id:readbuf, timestamp:readbuf` |
| `pc_frame_message_encode` | `json:readbuf` |
| `pc_frame_interruption_encode` | `id:u64, name:readbuf` |

Every readbuf/mutbuf expands to a pointer and uint64 byte length. The output is
last, including after the Audio scalar fields. A borrowed call returns uint64:
check the high 32-bit ABI status, then interpret the low 32 bits as a byte count,
`0x80000001` for invalid fields, or `0x80000002` for insufficient output capacity.
Each range is at most 1 MiB, mutable ranges must be disjoint, and allocations
remain the caller's responsibility. All validation/capacity failures preserve
output. Success leaves unused output capacity unchanged.

All string fields require complete UTF-8. Protobuf tags match the original
`protobuf.rs`: Text=1, Audio=2, Transcription=3, Message=4, Interruption=5. Default
nonoptional scalar zero and empty string/bytes fields are omitted. An empty Text
or Interruption is still encoded as a present oneof message. `has_pts=false`
omits PTS regardless of the supplied scalar; `has_pts=true` emits PTS even when
zero. Audio requires positive rate/channels and complete PCM16 channel frames.

Message data is preserved exactly, including whitespace, duplicate JSON keys and
number spelling. The current validator admits strict lexical JSON with bounded
nesting. Numeric conversion/range parity with `serde_json::Value` is still open:
for example `1e9999` is lexical JSON here, while the original default binary64
parser rejects it. The encoder therefore does not certify complete MessageFrame
validation parity yet. The separate JSON value admission work closes this gap.

The build manifest explicitly names dependencies and records every transitive
source/ABI hash. Its `.source.hia` snapshot contains the combined HIA program;
`assembled_source_sha256` binds that snapshot, while `source_sha256` continues to
identify the entry source. The compiler re-verifies the combined program and
resolves internal HIA calls before emitting machine code. Scalar implementation
helpers may appear in the compiler's export list; only the five entries above
are the documented frame encoder interface.

`test_frame_encode_native.py` checks original wire goldens, empty variants,
Unicode/transcription cases, random frame fields, PTS presence/full-u64 values,
PCM format rejection, JSON syntax, output atomicity, exact capacity, and actual
native composition. `pc_utf8_validate_range` is also verified on every subrange
of a mixed UTF-8/invalid-byte fixture and on out-of-bounds offsets.
