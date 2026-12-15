# GitHub native integration qualification at 21a0ce7

The exact application tree `051141307419579eb7c38820e060e9a69cccb7ea`,
[commit 21a0ce72231f98c7a3f7171ec17eca90556a16cc](https://github.com/TrillionniumFoundation/pipecat-rs/commit/21a0ce72231f98c7a3f7171ec17eca90556a16cc),
passed the native job in
[GitHub Actions run 49471975921](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49471975921).
The native job is `152294311939`, with conclusion `success`.

## Complete hosted native regression

| Observation | Actual result |
| --- | --- |
| Registered modules / built modules | 97 / 97 |
| Discovered test modules / completed test modules | 88 / 88 |
| Completed unittest tests | 966 PASS |
| Failures, errors, skips, expected failures, unexpected successes | 0 |
| Validation wall time | 298.445 seconds |
| Migration / build / execution return codes | 0 / 0 / 0 |
| Original stage deadlines | 600 / 600 / 1200 seconds |
| Test workers | 4 |
| Source files independently matched to Git blobs | 724 / 724 |
| Source unchanged throughout validation | Yes |
| Stage leaders reaped / remaining owned children | All / zero |

This run includes the new [word timestamp transformation](word_timestamps.md)
alongside the preceding 96 modules. Test counts refer to completed unittest
tests; individual tests execute additional corpus cases and native calls.
The discovery set, numerical corpora and deadlines were not reduced for this
qualification. There were no expected failures or skipped tests.

The migration gate remains a registration-consistency check. The exact tree
still records 52 baseline Rust crates: zero complete, eight partial, 44 not
started, and seven open migration gates. A passing integration test inventory
does not establish complete crate replacement.

## Independent artifact and source review

The downloaded artifact was checked against its GitHub-reported size and
SHA-256 before review. Every ZIP member was checked for an unambiguous relative
path, ordinary file type, uncompressed byte count and content hash. Nothing
from the downloaded archive was executed during this review.

The reviewer reconstructed the exact source inventory from the tested commit's
Git tree, verified each source's Git blob identity and SHA-256, and checked the
724 recorded sources against both the validation and migration reports.
The 97 modules agree across recursive source discovery, the migration registry,
build requests, aggregate build report, validation report and individual build
receipts. The 88 test modules agree across source discovery and every final
test report. Their completed test counts sum to 966; every test log ends in
the corresponding successful unittest result.

For all 97 modules, the reviewer reconstructed the exact HIA dependency
composition from source and ABI blobs. It checked the assembled source bytes,
all recorded input identities, canonical Core hashes, function and operation
counts, object and shared-library hashes, build request/receipt agreement, and
each ELF's actual exported symbols and unresolved imports. The existing direct
machine-code and absence-of-fallback claims remain bound to those artifacts.
Execution evidence comes from the completed test reports, rather than from
build success alone.

The new word-timestamp shared artifact has SHA-256
`2c0279be53dae341cd8856f5f27fc519ba9ce9cbe99a1c8d372af04aa1051262`,
identical to the separately qualified local artifact. Its only unresolved
imports are `abort` and `memcpy`. That identity check complements the actual
CI execution of its nine native tests; it is not a cold-selfhost qualification.

## Retained evidence

The complete native reports, test logs, build requests and receipts, ABI
manifests, and independent review are retained in
[native_validation_21a0ce7.json.gz](evidence/native_validation_21a0ce7.json.gz).

| Evidence | Identity |
| --- | --- |
| GitHub native artifact | `16849745698` |
| Downloaded ZIP bytes | 20,204,676 |
| Downloaded ZIP SHA-256 | `13cf0bc47cb7038c6151eadb957bc6909ab8f4e1bf67dbc408d92ec4f6aa4cb4` |
| Retained exact UTF-8 files | 854: 849 native artifact files and five review/provenance files |
| Retained gzip bytes | 659,159 |
| Retained gzip SHA-256 | `6d8c90a72cd4962802a15f715ea26c1c737bc0a39394a00c191fc93c242e738c` |
| Uncompressed envelope bytes | 6,890,068 |

The archive follows `pipecat.hia.native-validation-archive.v1`; each embedded
file has its original UTF-8 bytes, length and SHA-256. All 854 entries were
read back and verified after compression. The complete ZIP inventory retains
hashes for the omitted composed source, canonical Core, object and shared
binary payloads. These large payloads are not duplicated in the documentation
archive.

The separate static-audio job `152294312196` also has GitHub conclusion
`success`. Its artifact is not included in this native archive and its full
cold qualification was not re-audited here. The preceding independently audited
static-audio and historical timeout records remain in the
[8e40b537 evidence](native_validation_8e40b537.md).

This result belongs to the exact 97-module tree above. The subsequently added
single-call Bedrock Prepare and raw JSON Prepare modules require their own
integration result. It does not establish complete HIA replacement, production
activation, live provider/device acceptance, scheduling guarantees or removal
of the existing Rust implementation.
