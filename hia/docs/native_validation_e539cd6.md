# Complete 100-module native integration qualification

The complete application tree `96eed489c73b7136553a0a52bffae4ba0dc8b5f0`,
published as [e539cd65819d12ed9ff6977ab9f01ae8c3a411a7](https://github.com/TrillionniumFoundation/pipecat-rs/commit/e539cd65819d12ed9ff6977ab9f01ae8c3a411a7),
passed the full hosted native gate on the local Linux x86-64 executor.
The detached checkout used local commit
`aa185f42c27d609e3ada882c53ba19810ec9bdad`; its complete Git tree is identical
to that published commit. Both commit objects and the common tree identity are
retained with the evidence. This result is a completed local execution, not a
claim about a pending or superseded GitHub Actions run.

## Complete regression result

| Observation | Actual result |
| --- | --- |
| Registered modules / built modules | 100 / 100 |
| Discovered test modules / completed test modules | 93 / 93 |
| Completed unittest tests | 1,006 PASS |
| Failures, errors, skips, expected failures, unexpected successes | 0 |
| Validation wall time | 470.057 seconds |
| Migration / build / execution return codes | 0 / 0 / 0 |
| Original stage deadlines | 600 / 600 / 1,200 seconds |
| Test workers | 4 |
| Recorded source files independently matched to Git blobs | 760 / 760 |
| Source unchanged throughout validation | Yes |
| Stage leaders reaped / remaining owned children | All / zero |

The inventory includes the new [single-call Bedrock Prepare](bedrock_prepare.md),
[raw JSON Bedrock Prepare](bedrock_prepare_json.md), and
[compact word-completion state bank](word_completion_bank.md). It also includes
the fixed-composition loader controls for both Prepare profiles. Test counts
refer to completed unittest tests; corpus cases, allocation fault injections
and individual native calls are counted separately in the component evidence.
The existing deadlines, discovered tests and numerical corpora were preserved.

## Source and artifact custody

The reviewer reconstructed the exact source inventory from the published Git
tree, verified every recorded file's Git blob identity and SHA-256, and checked
the source inventory against the validation and migration reports. All 100
modules agree across recursive discovery, registry entries, individual build
requests and receipts, the aggregate build report, and the validation report.
The 93 test modules agree across source discovery and final test reports. Their
completed test counts sum to 1,006, and every test log ends in the corresponding
successful unittest result.

For ordinary modules, the reviewer independently reconstructed the HIA source
composition from the dependency and ABI blobs. For the two explicit checked
Core profiles, it used the exact frozen filesystem-only profile loader and
independently matched every returned source, ABI, author and plan identity to
Git objects. The Value Prepare profile binds 25 input records; the raw JSON
profile binds 28. Their recorded composition material and entry HIA bytes were
checked directly. No author or compiler was executed to obtain those input
identities.

For every module, the review checked canonical Core hashes, function and
operation counts, object and shared-library hashes, build request/receipt
agreement, and actual ELF exports and unresolved imports. The two composition
receipts retain whole-Core verification and unchanged compiler-limit flags.
The raw JSON driver's Core preserves all 217 base Prepare function definitions
exactly and adds three functions. The recorded whole-Core sizes are 260,297
nodes for Value Prepare and 261,555 for raw JSON Prepare, below the unchanged
262,144-node limit. This does not qualify the larger profiles for cold selfhost.

All 97 modules from the earlier
[21a0ce7 GitHub qualification](native_validation_21a0ce7.md) retain identical
source material, canonical Core, object bytes, shared-library bytes, exports
and imports. The three added shared libraries match their separately qualified
artifacts:

| Module | Functions / operations | Shared-library SHA-256 |
| --- | --- | --- |
| `services/bedrock_prepare` | 217 / 17,593 | `c0b60a47a2fcdb3ff6922e039b0e3d9e9e06b34640857c3a8b73ace8a768865c` |
| `services/bedrock_prepare_json` | 220 / 17,687 | `ecc7acd3b518a2be529009049cede0204b23df6085da3c9c6f5cf581b1708411` |
| `text/word_completion_bank` | 143 / 8,663 | `e8ee097670ccc226e4d67de635394f7f7960016cbd128b555b07a47ed948aff3` |

Each of these three libraries imports only `abort`, `calloc`, `free`, `memcpy`,
`memmove` and `memset`. The existing direct machine-code and absence-of-fallback
claims remain bound to the inspected binaries. Native execution evidence comes
from the completed test suite; this artifact review did not execute binaries.

## Retained evidence

The complete native reports, test logs, build requests and receipts, ABI
manifests, source custody records and review are retained in
[native_validation_e539cd6.json.gz](evidence/native_validation_e539cd6.json.gz).

| Evidence | Identity |
| --- | --- |
| Retained exact UTF-8 files | 892: 886 execution reports/logs and six review/provenance files |
| Retained gzip bytes | 982,474 |
| Retained gzip SHA-256 | `38f278d0bd033e62d5af6337bcd03465b73ee14bd8e3dc4fc727ab9e3b49763c` |
| Uncompressed envelope bytes | 8,606,393 |
| Complete native artifact inventory | 903 files, 140,946,993 uncompressed bytes |
| Native artifact checkpoint gzip bytes | 22,594,616 |
| Native artifact checkpoint SHA-256 | `bffcb50e1202950f7140a449556310ffb2bd7a27aa347ac914761620f7b0d13b` |

The retained report archive follows `pipecat.hia.native-validation-archive.v1`;
each embedded file has its exact UTF-8 bytes, byte count and SHA-256. All 892
entries were read back and verified after compression. The complete native
artifact checkpoint was also read back: all 903 ordinary relative paths, byte
counts and content hashes matched its inventory, including the 503 native
reports copied into the report checkpoint. Large composed-source, canonical
Core, object and shared-library payloads are not duplicated in the documentation
archive; their complete identity inventory is retained there.

## Qualification boundary

The migration check remains a registration-consistency check. This tree still
records 52 baseline Rust crates: zero complete, eight partial, 44 not started,
and seven open migration gates. Passing 100 native components does not retire
the original Rust implementation or activate a complete application route.

This gate does not claim live cloud-provider/device acceptance, HTTP/TLS effect
integration, production scheduling guarantees, or complete HIA selfhost. The
separate static-audio cold qualification remains documented in the
[8e40b537 evidence](native_validation_8e40b537.md). Later source changes and new
modules require their own recorded integration result.
