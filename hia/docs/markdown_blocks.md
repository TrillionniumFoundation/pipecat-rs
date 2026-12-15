# Native Markdown block-filter state

`text/markdown_blocks` implements the original public
`MarkdownTextFilter::remove_code_blocks`, `remove_tables`,
`handle_interruption`, and `reset_interruption` methods in HIA. The contract is
the [unchanged original implementation](../../rust/crates/pipecat-text/src/markdown_text_filter.rs).
The complete `filter()` method, Markdown settings and CommonMark conversion
remain separate migration work.

Scanning, UTF-8 admission, trimming, state transitions and output publication
execute in the native library. Python authors HIA and transports test bytes;
there is no production text-filter callback or Rust runtime dependency.

## Executed qualification

Seven independent tests passed in both modes: **fresh, 3.706 seconds**, and
**retained, 4.292 seconds**. The test-only oracle compiles complete unchanged
`pipecat-core` and `pipecat-text` crates with locked Rust 1.99.1 dependencies,
then calls the four public methods. It neither copies their algorithms nor
accesses private fields.

| Observation | Actual result |
| --- | --- |
| Original corpus | 2,486 traces, 4,972 actual trace FFI calls per fresh replay |
| In-profile native comparisons | 2,484 traces, 28,700 public-method operations |
| Main suite | 94,862 native calls per complete run |
| Protected-page controls | 260 cases, 780 child native calls |
| State flags | All five reachable values, 0 through 4, exercised |
| Source custody | Fourteen native/test input files bound before and after execution |

The original-success cases `extent/1048577/code` and
`extent/1048577/tables` exceed the 1 MiB borrowed-buffer limit. These explicit
profile exclusions are not counted as matching traces. Exact 1 MiB inputs are
exercised. Controls cover all 25 Rust Unicode whitespace scalars, information
separators that Rust preserves, mixed-case table tags, repeated delimiters,
interruption histories, capacity atomicity, malformed state/UTF-8, unaligned
and adjacent buffers, read-only overlap and released prior input/work mappings.

The original ai395 archive was recovered in 17 pages pinned to one version.
Its 1,062,612 bytes, each page, 102 build-source bindings and 13 artifact
bindings were independently checked. The three oracle sources were published
unchanged in commit `dcdcea09d763341433e395e817e4b63c19023b79`. The independent
GitHub workflow is not counted as successful before its result is inspected.
Complete logs, build receipt, hashes and transfer evidence are retained in
[markdown_blocks_native.json.gz](evidence/markdown_blocks_native.json.gz).

## Borrowed interface

Each buffer becomes a pointer and `u64` extent. The wrapper returns `u64`:
foreign admission status occupies the high 32 bits and the Core result the low
32 bits. Interpret the Core result only when foreign admission succeeds.

| Export | Arguments |
| --- | --- |
| `pc_markdown_blocks_init` | state `mutbuf` |
| `pc_markdown_blocks_snapshot` | state `readbuf`, output `mutbuf` |
| `pc_markdown_blocks_size` | state `readbuf`, operation `u32`, source `readbuf`, work `mutbuf`, metadata `mutbuf` |
| `pc_markdown_blocks_write` | state `mutbuf`, operation `u32`, source `readbuf`, work `mutbuf`, output `mutbuf`, metadata `mutbuf` |

Operations 0/1 filter code/tables; 2 interrupts; 3 resets interruption. The last
two require empty source and produce empty text. All text must be UTF-8. Work
needs at least the source length and metadata needs 16 bytes. Each borrowed
extent is at most 1 MiB; mutable views must be disjoint from every other
nonempty view. Callers supply live allocations and serialize state mutation.

| State offset | Encoding | Meaning |
| --- | --- | --- |
| 0 | little-endian `u32` | `0x314b424d`, bytes `MBK1` |
| 4 | little-endian `u32` | Version 1 |
| 8 | little-endian `u32` | Bit 0: code; bit 1: table; bit 2: interrupted |
| 12–31 | zero bytes | Reserved |

Only flags 0 through 4 are accepted. Interruption clears both block flags;
reset clears interruption. Init writes exactly 32 bytes and snapshot copies
exactly 32 validated bytes, preserving unused capacity.

Metadata contains output byte length as `u64` at offset 0, resulting flags as
`u32` at offset 8, and version 1 as `u32` at offset 12. Size observes the next
result without mutating persistent state. Write computes into work, admits
result capacity, then publishes text, flags and metadata. No trailing NUL is
added and no caller pointer is retained.

Work is scratch and may change before a result-capacity refusal. Persistent
state, output and metadata remain unchanged on Core failure. Success preserves
unused output and metadata tails. Core results are zero, `0x80001a01` for bad
operation/input, `0x80001a02` for invalid state and `0x80001a03` for capacity.
Foreign preflight comes first; Core state validation precedes operation/input
admission, and complete UTF-8 validation precedes capacity decisions.

## Original delimiter rules

Code filtering uses nonoverlapping literal triple-backtick delimiters. An
existing block closes at the first delimiter and trims its suffix. A new
delimiter preceded only by whitespace enters a block and returns empty text,
even if more delimiters follow in that input. An inline sequence with at least
two delimiters joins the prefix before the first and suffix after the last
using one ASCII space, then trims. A single inline delimiter starts a block
after returning the trimmed prefix.

Table filtering first removes complete case-insensitive literal
`<table>...</table>` matches with the original non-greedy order. An already
open table then resumes after the last remaining closing delimiter; otherwise
the first remaining opening delimiter starts a block. Attributes are not part
of these literal tags. Rust Unicode trimming preserves U+001C through U+001F.
Interrupted calls return their original text without trimming or filtering.

## Native build

The ordinary closure has **58 functions and 1,480 operations**, using the
existing `text/literal` dependency and unchanged compiler limits. Its only
unresolved symbols are `abort` and `memcpy`; filtering allocates no private
heap owners. Core SHA-256 is
`3af86a4c09672f1e2adf15f4cea63bb73585416b24d44e2e8550182e91f57ea9`.
Shared-library SHA-256 is
`cf95c97ebd0b294b001ce79b62d0532ab89abfa07be15460ac9451fd234aae79`.
This qualifies hosted compilation and native execution. Cold selfhost,
complete Markdown filtering and processor integration remain open.
