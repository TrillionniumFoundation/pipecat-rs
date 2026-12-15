# GitHub native integration qualification at 8e40b537

The exact application tree `88ae9e1d8e1c8eb9d9e480a767ba0c1d68546468`,
[commit 8e40b5373306e6c2311f747d2cf55161b7471b08](https://github.com/TrillionniumFoundation/pipecat-rs/commit/8e40b5373306e6c2311f747d2cf55161b7471b08),
passed both jobs in the actual
[GitHub Actions run 49469176139](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49469176139).
The native job is `152284953154`; the separate static audio job is
`152284953325`. Both job conclusions are `success`.

## Complete hosted native regression

| Observation | Actual result |
| --- | --- |
| Registered source modules / modules built | 96 / 96 |
| Discovered test modules / completed test modules | 87 / 87 |
| Tests completed | 957 PASS |
| Failures, errors, skips, expected failures, unexpected successes | 0 |
| Validation wall time | 499.385 seconds |
| Migration / build / execution return codes | 0 / 0 / 0 |
| Test workers | 4 |
| Execution deadline | Original 1200 seconds |
| Migration and build deadlines | Original 600 seconds each |
| Recorded application source files matched to Git blobs | 718 / 718 |
| Source bytes unchanged throughout the CI run | Yes |
| Stage leaders reaped / remaining owned children | All / zero |

The test count is the number of completed unittest tests. Individual tests may
exercise many more corpus cases and native calls. The qualification retains the
original test discovery and deadlines; no test was skipped to obtain this pass.

The post-download review independently reconstructed the source inventory from
the commit's Git tree and compared every recorded SHA-256 against the actual Git
blob bytes. The 96 module names agree across that inventory, the frozen
migration registry, the aggregate build report, and every module receipt. The
87 test names agree with recursive discovery in that same tree, the expected
inventory, the final aggregate report, and each individual report and test log.
Per-module test counts sum to 957, and every completed log ends with `OK`.

For every module, the review reconstructed the exact dependency composition
from the frozen HIA and ABI blobs. It checked the resulting source bytes, each
dependency identity, the recorded canonical Core hash, function and operation
counts, both native artifact hashes, and the build request/receipt agreement.
It also re-inspected all 96 shared ELF dynamic export and import inventories.
The object and shared-library receipts retain their actual direct-machine-code
claims and their explicit absence of C, Rust, LLVM, assembler, or fallback
code generation. These receipt checks do not turn a build receipt into an
execution result; execution is established separately by the completed CI test
reports.

The migration report is a registration-consistency check. It still records
zero complete crates, eight partial crates, 44 unstarted crates, and seven open
migration gates. This integration pass does not change those project-level
completion claims.

## Separate static audio and cold compiler qualification

The same workflow also completed the bounded static audio route documented in
[audio_filters.md](audio_filters.md). Its four G.711 executables were emitted by
the qualified HIA successor and then actually executed in 74 cases. This is a
separate observation from the hosted 96-module build above.

| Static-route observation | Actual result |
| --- | --- |
| Cold replay | `COLD_SELFHOST_REPLAY_PASS` |
| Cold replay deadline / observed time | Original 180 seconds / 142.696885966 seconds |
| Cold isolation and custody checks | 11 / 11 true |
| Nested fixed-Core qualification checks | 5049 / 5049 true |
| Cold source-manifest entries | 1135, exactly matching the pinned support contract |
| Original successor generations | B1 = B2 = B3 by SHA-256 |
| Modified-source control | R1 differs from R2; R2 = R3; modified result differs from original |
| Static executable outputs | Four x86-64 `ET_EXEC` files, with RX load and non-executable RW stack |
| Executable cases | 62 input/output cases, four fragmented-pipe cases, eight SIGPIPE controls |
| Final cold process cleanup | Leader reaped, kernel `ECHILD` observed, zero remaining children |

The review bound the full nested qualification report to its recorded hash and
the cold report to both the filter build and executable qualification reports.
It fetched the support contract at the exact pinned Hepta commit
`dafd797f12c3175241d5977166a243db51b2cea7`, verified its Git blob
`522979508ed6a592fcb3a8a4867ad0bd18b9b1a4`, and matched the complete 1135-entry
manifest. It reconstructed each filter's reordered HIA source from the two
application input modules and checked all four source and executable hashes.
The recorded output hashes agree with their expectations, including intended
error exits and SIGPIPE behavior.

The four pipe cases record parent fragmentation and backpressure. They
explicitly do **not** claim observation of the child's individual short-write
syscalls. Cold qualification covers the fixed canonical Core subset named in
the original report; it does not qualify all 96 application modules through a
cold selfhost path or claim whole-language selfhosting.

## Preserved earlier DTMF timeout

The archive also retains the actual failed native result from
[run 49461427975](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49461427975),
commit `be68a994e4d9deed52e8367c1fda9180df545891`, tree
`f8562ba1863a1b8639b78a14d98c5db5f8ff1eb0`. Its native job is
`152259190585` and its conclusion remains `failure`.

| Earlier observation | Preserved result |
| --- | --- |
| Native modules built | 90 / 90 PASS |
| Test modules with final reports | 81 / 82 |
| Completed tests recorded | 912 |
| Only unfinished module | `test_dtmf_assets_native.py` |
| Execution-stage result | Deadline reached at the original 1200 seconds; return code 124 |
| Aggregate test status at interruption | `RUNNING`, incomplete inventory |
| Overall validation result | **FAIL** |
| Reported source stability and final owner cleanup | Unchanged source; complete cleanup; zero remaining children |

The unfinished worker had entered
`test_01_retained_and_live_original_resources` and did not publish a final
`tests.json` or an `OK` result. Its partial log is preserved exactly. No result
is inferred for that interrupted test.

The subsequent
[DTMF change 0ba5869](https://github.com/TrillionniumFoundation/pipecat-rs/commit/0ba586934224dbd43e9836f35ed715ec84287283)
added the optional native phase-bank path described in
[dtmf_assets.md](dtmf_assets.md). The original resource pack, retained 34-case
fixture, original Rust oracle, and oracle-building inputs have identical hashes
between the failed and passing runs. All six original test names remain. The
test-source difference adds full state/output/work witness comparisons with
strict one-to-one pairing of those same 34 cases. It does not reduce that
resource corpus. The passing 8e40 run completed the original DTMF module's six
tests in 50.234 seconds of observed worker time and also passed the three
additional automatic-cache tests, including allocator-failure and owner-erasure
controls.

The earlier failure's commit/tree, original source manifests, build artifacts,
and cleanup records were checked and retained. The complete per-file Git-blob
audit described above applies to the successful 8e40 tree; it is not claimed
retroactively for every historical file in the failed tree.

## Retained evidence and artifact identity

The complete reports, logs, module build receipts, requests, ABI manifests, and
post-download review are retained in
[native_validation_8e40b537.json.gz](evidence/native_validation_8e40b537.json.gz).
The archive uses the existing `pipecat.hia.native-validation-archive.v1` envelope
with exact UTF-8 file bytes, byte lengths, and SHA-256 values.

| Downloaded GitHub artifact | ID | ZIP bytes | SHA-256 |
| --- | --- | ---: | --- |
| 8e40 native validation | 16845673857 | 19915915 | `4977967f19e41c98fd196257a0085edd10f62a77702be880006fc07d44cb7f83` |
| 8e40 static audio and cold qualification | 16846118803 | 2803048 | `e70e9064d5ab1e777310a2cf9a06422be2b456f111ce252d2585733ba71948c3` |
| be68 failed native validation | 16844799464 | 16943019 | `6e496eb2fd8fea0582bffb97865a0d56c65e2bc781e400640f99e8f396808fe3` |

The retained gzip is **4011028 bytes**, with SHA-256
`5d924ac7d57020be7e473db56e0495afdcff8108da1eda522d037f3ecf455e88`.
It contains **1652 exact files**: 840 from the passing native artifact, 12 from
the separate static artifact, 788 from the earlier failed artifact, and 12
review/provenance files. This includes the complete nested cold qualification
report. Complete downloaded ZIP inventories retain hashes even for omitted
members. Standalone `.o`, `.so`, executable, composed-source, and Core payload
files are not embedded in this documentation archive. No downloaded executable
was run during the post-download review, and no old test was rerun to change
the historical result.

This qualification covers the exact 96-module tree above. The later
`text/word_timestamps` and `services/bedrock_prepare` implementations are outside
this run and require their own qualification. It does not establish whole-project
HIA completion, live provider or physical-device acceptance, hard real-time
guarantees, production activation, or deployment readiness.
