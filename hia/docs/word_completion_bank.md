# Compact WordCompletionTracker bank

This native helper preserves several qualified WordCompletionTracker states in
one caller-owned byte buffer. It is a persistence component for the TTS owner,
not a replacement definition of the original slot, context, playback, or frame
identity rules. The original default limits of 32 contexts and 256 slots are
unchanged. The helper introduces an explicit byte profile: its bank extent and
used prefix are at most 1 MiB. A TTS owner using a separate metadata buffer must
also enforce its documented combined metadata-plus-bank byte profile.

The bank stores only actual tracker and map prefixes. It restores the original
qualified layout before calling the frozen tracker validator or allowing an
event to proceed. Source spans, source references, all segment records, overflow,
last completion evidence, suppression, independent has-LLM flag, generation,
and already-advanced map cursors remain original bytes.

## Native API

All exports are in text/word_completion_bank. Borrowed exports use the existing
foreign ABI: each view is a pointer and extent; the u64 result contains foreign
admission status in its upper 32 bits and the Core result in its lower 32 bits.
Every individual view is limited to 1,048,576 bytes. Unaligned buffers work.
Read/mutable overlap, null nonempty extents, and pointer wrapping are refused by
the qualified foreign adapter.

| Export suffix, after pc_word_completion_bank_ | Parameters | Core success |
| --- | --- | --- |
| init | mutable bank | 0; initializes a 32-byte empty bank |
| validate | read-only bank | 0; checks the complete bank and every restored tracker/map pair |
| used | read-only bank | current used bytes, after the same complete validation |
| put | mutable bank, u64 key, read-only tracker, read-only map | 0; replaces the same key or inserts a new sorted record |
| unpack | read-only bank, u64 key, mutable tracker, mutable map | 0; restores exact owned prefixes |
| remove | mutable bank, u64 key | 0; removes the record and erases the retired tail |
| clear | mutable bank | 0; erases the complete used bank prefix after structural validation |

Keys are unsigned u64 values, sorted strictly; 0 and u64::MAX are valid.
The aggregate owner uses the original SegmentId.serial and independently binds
owner and generation. This bank issues no identifier, advances no global frame
counter, and claims no cross-instance identity contract.

init is a constructor for available output storage. It writes only the new
32-byte header. When retiring a previously populated bank, call clear before
initializing that storage again; initialization alone does not erase old payload
outside the new prefix. clear invalidates the erased bank. It intentionally
allocates nothing and does not require semantic reconstruction of each record,
so the owner can erase a structurally bounded bank on a semantic termination.
The caller's tail outside the previous owned prefix is preserved.

## Exact layout and compression

All integers use little-endian u64.

| Bank header byte offset | Meaning |
| --- | --- |
| 0 | magic 0x31424357 (WCB1) |
| 8 | used prefix, including the header |
| 16 | record count |
| 24 | layout version 1 |

Each variable record has a 32-byte header, followed immediately by tracker
prefix bytes and map prefix bytes.

| Record header byte offset | Meaning |
| --- | --- |
| 0 | unsigned serial key |
| 8 | tracker prefix length |
| 16 | map prefix length |
| 24 | restored map owned length |

The tracker's full owned length is 135,424 bytes. Its header field at offset 8
is the actual used prefix, not that full owned length:

    256 + saved word bytes + saved overflow bytes + saved source bytes

Those byte counts are at tracker offsets 96, 112, and 128. The omitted remainder
must be zero. put checks every omitted byte before accepting the pair.

The map's full owned length is its header field at offset 8, at most 528,672
bytes. Its compact prefix ends at:

    overflow storage start (map offset 256) + actual overflow bytes (offset 224)

This retains every map header field, all three source texts, alignment padding,
every 80-byte segment record, and the used overflow. The omitted remainder of
the reserved overflow region must be zero. put checks that condition too.
No segment or string offset changes.

Restoration zeroes exactly 135,424 tracker bytes and the declared map owned
length, then copies the stored prefixes into their original locations. Output
tails beyond those owned lengths remain untouched. put refuses otherwise valid
opaque states with nonzero omitted padding using BAD_PAIR: losing those bytes
would violate the exact-state contract. Qualified native constructors, updates,
and resets already initialize and retire these regions to zero.

The smallest record is 576 bytes before any text/segment payload. There is no
fixed allocation or per-slot bank reservation and no hidden reduction of the
original 256-slot count. Large individual texts can consume the byte profile
before the original slot limit; that is explicitly a new native profile refusal,
not a claim that the original Rust default rejected that input.

## Validation, transaction, and ownership

Structural admission checks bounded header and record spans before loading
embedded fields, exact prefix lengths, magic/version, sorted unique keys, and
the final record ending exactly at used. Subtraction-based span guards precede
all potentially oversized additions or memory operations.

A nonempty semantic validation uses two private owners, 135,424 and 528,672
bytes. It restores and validates every record with the frozen _pc_wct_valid,
including records other than the requested key. The owners are reused across
records, then their full allocations are zeroed and dropped on success or
failure. Failed allocation at either point leaves caller storage unchanged.
An empty bank needs no allocation.

put completes whole-bank and incoming-pair validation, verifies omitted zero
padding, finds the insertion/replacement position, and checks the exact resulting
size before its first write. It then moves the existing tail, copies the exact
new record, erases any retired bytes, and publishes used/count. remove similarly
performs every fallible check before moving and erasing. unpack validates the
entire bank, locates the key, and checks both output capacities before its first
write. These mutation phases contain no allocation, parser, UTF-8 validation,
or semantic operation that can later return failure.

When integrated into the aggregate owner, the owner still stages both metadata
and bank before publishing either. The bank transaction does not by itself make
an unrelated metadata write atomic. Text completion is not playback confirmation.

## Additional Core refusals

| Code | Name | Meaning |
| --- | --- | --- |
| 0x80001701 | BAD_BANK | malformed compact structure |
| 0x80001702 | BAD_PAIR | a reconstructed or incoming tracker/map pair is invalid, or omitted padding is nonzero |
| 0x80001703 | NOT_FOUND | requested key absent |
| 0x80001704 | SMALL | caller output capacity below the measured size |
| 0x80001705 | ALLOC | a private validation owner could not be allocated |
| 0x80001706 | PROFILE | proposed bank used prefix exceeds 1 MiB |

These are representation and infrastructure results introduced by this native
component. They are separate from original AlignmentError behavior. In
particular, capacity, allocation, and byte-profile refusals must discard the
aggregate owner's private stages and preserve its prior live state, rather than
being relabeled as an original semantic cancellation.

## Compiler scope and qualification

The generated module adds 18 functions. Its complete unchanged dependency
closure contains 143 functions and 15,319 source lines, within the pinned hosted
256-function, 16,384-line profile. It does not fit the distinct 128-function cold
selfhost profile. All production business code is emitted HIA; Python authors
the source and transports test bytes only.

The final native qualification passed all seven tests in 46.504 seconds after
rebuilding the temporary native artifacts lost during an executor replacement.
The source snapshot stayed unchanged throughout the recorded run. The complete
log, source digests, three build receipts, loaded artifact digests, and counters
are retained in evidence/word_completion_bank_native.json.gz.

- All 808 retained original Rust traces, including all 263 upstream tracker
  traces, were also freshly called against the original CI-built Rust library.
  Every 7,444 event result and 9,014 snapshot matched. The bank performed 8,229
  exact owned-byte pack/unpack roundtrips before continuing the original event
  sequence. The original observations digest remains
  29285a22d513e449fe6208d0723d7e7deb71d9d2f5950b2f168d3520ac080d99.
- A simultaneous 256-record bank exercised unsigned ordering, zero and maximum
  keys, first/middle/last replacement, growth, shrinkage, removal, and erasure.
  All resulting bank bytes matched an independent layout-only serializer.
- Capacity and byte-profile tests admitted an exactly 1,048,576-byte bank and
  atomically refused both an additional record and an oversized replacement.
  Large 197,264-byte records independently showed the byte profile being reached
  before the original 256-slot limit, without relabeling the refusal.
- Malformed compact spans, duplicate keys, invalid embedded tracker/map state,
  a damaged non-target record, UTF-8, and nonzero omitted padding were refused
  without changing external state or output. Structural clear remained usable
  for a structurally valid but semantically damaged pair.
- Real malloc/calloc interception covered 41 native calls, including both
  allocation failure positions across 11 nonempty operation scenarios: 22
  failures and 8 allocation-free paths. No tracked owner remained live and no
  freed owner contained nonzero bytes. A deliberately dirty free first verified
  that the observer could detect omitted erasure.
- Foreign extent/null/wrap/alias checks, unaligned buffers, caller tails, direct
  machine-code claims, undefined symbol allowlisting, and deterministic author
  regeneration all passed.

The bank continuation tests qualify this persistence component. They do not
complete the separate aggregate-owner transition/output rules or establish a
new process-global frame identity implementation.
