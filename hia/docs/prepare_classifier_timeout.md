# Prepare classifier timeout and expected-crash controls

The 98-module GitHub native run at
[`12d17b9b98ba397fa2920ea8a17383e087be6ce4`](https://github.com/TrillionniumFoundation/pipecat-rs/commit/12d17b9b98ba397fa2920ea8a17383e087be6ce4)
**failed**. All 98 native modules built, and the final report contains 983
completed unittest tests with one error: the independent Prepare name-classifier
review exceeded its existing 120-second subprocess deadline. The native job is
[152305727846 in run 49475021876](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49475021876/job/152305727846).
The successful static-audio job does not change that native result.

## Historical evidence

The retained native artifact ZIP has 21,103,874 bytes and SHA-256
`5a03e526951a14f944df459b17905c3d6ee9af2d23eb1bb13ddf643cb3469a96`.
The review independently matched all 737 recorded source files to their Git
blobs and SHA-256 at tree `b566d59438fb7dd397997a8796a065ee8cb5156a`.
All 391 emitted source, Core, object and shared-library files present in that
ZIP match the corresponding bytes in the retained
[100-module native checkpoint](native_validation_e539cd6.md). This comparison
preserves artifact custody; it does not convert the failed test execution into
a pass. All 863 original JSON reports and logs, excluding large canonical Core
payloads, are retained unchanged in the evidence below.

The old helper did not report phase progress, so the failed job cannot identify
whether compilation, valid-span comparison or expected-crash checks consumed
the time. The crash-collector explanation remains a hypothesis for this
particular failure. Local runs of the old helper had passed.

## Narrow harness change

The original invalid-span checks fork 192 children and require each child to
terminate with the actual native `SIGABRT`. They set `RLIMIT_CORE` to zero.
Linux [core(5)](https://man7.org/linux/man-pages/man5/core.5.html) documents that
this resource limit is ignored when core dumps are piped to a program.
[PR_SET_DUMPABLE](https://man7.org/linux/man-pages/man2/PR_SET_DUMPABLE.2const.html)
provides an explicit per-process control over dump production.

The updated helper sets and reads back `PR_SET_DUMPABLE=0` only inside each
expected-crash child. A failed policy change exits with a distinct non-signal
status, which fails the trap assertion. Each native function must still abort;
the parent still checks the exact signal, immutable input buffers and canaries.
The helper verifies that the parent's dump policy remains unchanged.

No production HIA operation, classifier input, expected ordinal, case count or
deadline changes. The helper now emits flushed phase progress and records stage,
build, valid-span and trap timings. If the full-suite wrapper times out, its
failure retains the last phase diagnostics. The focused GitHub workflow uses
the existing descendant-owning stage supervisor and the same 120-second budget.

## Completed local verification

The complete Git tree `8f647bac8cd9a3b2f8f4f2874ecb2259f5cad88d`, published as
[`d9f6aea4b652172e5cde3c2f1d65f52cf24b066d`](https://github.com/TrillionniumFoundation/pipecat-rs/commit/d9f6aea4b652172e5cde3c2f1d65f52cf24b066d),
was tested in a detached checkout under local commit
`d7374311a8c5d95bb5cb82f3fb90fe1c2c039d04`. Both commit objects and their identical
tree are retained. Unrelated TTS development was absent from that checkout.
The exact Python body of the new workflow ran locally with the pinned compiler.

| Observation | Result |
| --- | --- |
| Valid-span cases / native calls | 182,938 / 365,876 |
| Valid-span observation SHA-256 | `774d3cadb87e41b221cadfcbd71b812fb73dd4ab678ad426acf7392a7aecdfcf` |
| Actual `SIGABRT` children | 192, all non-dumpable |
| Trap observation SHA-256, before and after | `3930789bdd7e6503f25f61771721aebb4788ce8d23f51e8a87c2fa51ebcde28f` |
| Fresh review elapsed time | 5.666754 seconds |
| Stage / build / valid-span / trap time | 0.014302 / 1.777289 / 3.420889 / 0.452638 seconds |
| Original suite test method, separately executed | 1 PASS, 6.895920 seconds |
| Supervisor deadline / result | 120 seconds / PASS |
| Source unchanged / remaining owned children | Yes / zero |

Before/after trap comparison ran the actual old and new helpers against the
same source-bound library. A fresh compilation with the updated helper produced
the same canonical Core and shared-library bytes as the old helper:

| Artifact | SHA-256 |
| --- | --- |
| Canonical Core | `49a400d697b74887da8f84782017b228defa77174680f4def631e473e212e990` |
| Shared library | `2352beeb998e8396cc16cf35e3d77484969db075cd2c317fbf5fe920e885b89a` |

All 11 helper-recorded source identities were independently matched to the
published Git commit. The separately executed suite method is the exact
formerly failing test and keeps its original 120-second timeout.

## Retained evidence and remaining gate

[prepare_classifier_timeout_12d17b9.json.gz](evidence/prepare_classifier_timeout_12d17b9.json.gz)
contains 883 exact UTF-8 files: historical reports, local fixed execution reports
and logs, and independent source/artifact reviews. Each embedded file records
its byte length and SHA-256; every entry was read back and checked.
The archive is 742,872 bytes, with SHA-256
`42e6fa64767294e2e6c5d4f8a927f9a9b81879d3c3b02b2c98b8a3598cc1532d`;
the uncompressed envelope is 7,310,445 bytes.

The new [focused GitHub run 49487505776](https://github.com/TrillionniumFoundation/pipecat-rs/actions/runs/49487505776)
has now completed successfully. The classifier took **4.334520276 seconds**
under the unchanged 120-second supervisor deadline. Its 182,938 semantic cases
produce 365,876 exact native comparisons; all 192 invalid-span child calls
terminate with the expected SIGABRT while the parent dump policy is unchanged.
Root verified all 768 source hashes against the tested commit and confirmed
that the CI shared library is byte-identical to the locally qualified one.
The process owner reaped its leader and all children without a timeout.

The successful runner artifact and complete source-bound reports are retained
in [prepare_classifier_ci_d9f6aea.json.gz](evidence/prepare_classifier_ci_d9f6aea.json.gz).
This closes the focused runner qualification for the repair. The earlier
98-module integration remains a recorded failure, its exact timeout cause is
not established, and later changes still require their own integration.
