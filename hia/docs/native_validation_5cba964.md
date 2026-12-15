# Complete 105-module native integration qualification

The exact published commit
[5cba964eb2264d5eaf9e14d61ccaeedfc583e706](https://github.com/TrillionniumFoundation/pipecat-rs/commit/5cba964eb2264d5eaf9e14d61ccaeedfc583e706),
tree `ccfde32f9a6fafa5e9ff10cb8d51ab16ac064983`, passed the complete local
Linux x86-64 native gate. The detached checkout contained that commit itself.
This report records the completed local execution. The GitHub native workflow
for that commit was superseded and cancelled; it is not represented as a pass.

## Observed result

| Check | Actual result |
| --- | --- |
| Registered and built native modules | 105 / 105 |
| Expected and completed test modules | 98 / 98 |
| Completed unittest tests | 1,047 PASS |
| Failures, errors, skips, expected failures, unexpected successes | 0 |
| Full validation wall time | 722.815 seconds |
| Migration, build, execution return codes | 0, 0, 0 |
| Original stage deadlines | 600, 600, 1,200 seconds |
| Parallel test workers | 4 |
| Source files independently verified against Git | 824 / 824 |
| Source changes during execution | None |
| Stage leaders reaped and process cleanup complete | All |
| Remaining owned child processes | 0 |

The five additions since the complete 100-module run are the shared TTS frame
identity owner, TTS alignment-to-Frame mapper, complete-aggregate TTS lifecycle,
Bedrock response-body owner and text extractor, and the public Markdown block
filter state. The gate also includes the fixed TTS Core-composition controls
and the corrected expected-trap child harness. Component documents retain the
separate fresh original-Rust comparisons; this full gate executes the committed
test inventory and retained reference observations.

The later `text/aggregated_sequencer` module has its own qualification. It is
not included in this 105-module count or in these 1,047 tests.

## Independent source and native artifact review

The reviewer read every recorded source from the Git object database at the
tested commit, checked its SHA-256, and compared its bytes with the detached
checkout. The inventory agrees between `source_hashes.json` and the final
validation report. No current working-tree additions enter this qualification.

Using the tested filesystem-only build-input loader, the review reconstructed
every ordinary module closure and each explicitly admitted Core composition.
It compared the composition material, dependency and author records, entry HIA
hashes, individual requests and receipts, and aggregate build report. Reading
these identities does not execute a composition author or import the compiler.

For every module the review recomputed the canonical Core hash, function count
and operation count, then checked the bytes and sizes of both the object and
shared library. Actual ELF exported and unresolved symbols were independently
read with `nm` and compared with the receipts. All 100 modules from the earlier
[100-module qualification](native_validation_e539cd6.md) retained identical
source composition, Core, object bytes, shared-library bytes and exports.

The compiler remains pinned to Hepta
`dafd797f12c3175241d5977166a243db51b2cea7`. Its lock hash is
`72bc68fcbf79e81e962c3660eb73bf617f232547ad9b70f3bc8db38d567c05e5`;
the verified source inventory contains 274 files and 6,148,698 bytes. Neither
compiler limits nor the migration, build or execution deadlines were increased.

## Retained evidence

The [compressed evidence](evidence/native_validation_5cba964.json.gz) retains
830 complete reports, logs and review records. Every embedded file carries its
byte length and SHA-256, and the compressed envelope was decoded and checked
against every retained byte before publication. This includes the full test
log, per-module execution reports, all build receipts, source inventory,
process ownership records, root source/artifact review and native archive
inventory.

The separate execution checkpoint also retains the actual native artifacts as
`pipecat-native105-artifacts.tar.xz`: 949 files, 150,206,754 uncompressed bytes,
7,235,540 compressed bytes, SHA-256
`6c81f8c983975719e5e5870883f5425ac3737bb916e4eefd840370164971b71f`.
Every archive member was read back and compared with its original byte length
and hash. The repository evidence contains the complete member inventory; the
archive is not required to reproduce the gate from the tested source commit.

## Scope

This qualifies the registered Linux x86-64 native components and their hosted
build/test route. It does not close full-crate replacement, native asynchronous
runtime composition, all provider transports, live provider/device acceptance,
the full SentenceX and CommonMark paths, or whole-program selfhosting. The
migration inventory still records zero fully replaced crates, eight partial
crates, 44 not-started crates and seven open whole-application gates. The Rust
reference remains necessary until those independently recorded conditions close.
