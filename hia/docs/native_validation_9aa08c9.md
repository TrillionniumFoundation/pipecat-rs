# Native integration qualification at 9aa08c9

The frozen source tree `f67e6223712bc7dae87361da042206b2838deffa`
([commit 9aa08c9](https://github.com/TrillionniumFoundation/pipecat-rs/commit/9aa08c9cba65024f67fe2ecb2dd54f2af101fcfc))
passed the existing hosted migration, build and execution gates.

| Observation | Result |
| --- | --- |
| Registered native modules built | 94 |
| Complete test-module inventory | 85 |
| Tests | 938 PASS |
| Failures, errors, skips, expected failures | 0 |
| Total observed wall time | 607.134 seconds |
| Migration / build / execution return codes | 0 / 0 / 0 |
| Execution deadline | Original 1200 seconds |
| Source bytes unchanged throughout | Yes |
| All stage owners reaped; remaining children | Yes; zero |

The complete original reports and per-module logs are retained in
[native_validation_9aa08c9.json.gz](evidence/native_validation_9aa08c9.json.gz),
with each file's byte length and SHA-256. Its archive SHA-256 is
`0da9b249b3b08815258c7ac2b92c64cd8fb6e12a911a5ed6b552924fab3c0fb8`.
The 351 archived files include each built module's source, ABI, dependency and
native artifact identity, the pinned compiler identity, complete test results,
and process-owner cleanup evidence. Compiled shared libraries and compiler
source bytes are not embedded.

An earlier run of the 93-module tree
`2e4a78198ff6a4774ea73d91c2c559813e5aa260` built every module but stopped after
398 tests when a progress report could not be written because the shared
workspace was full (`OSError: [Errno 28] No space left on device`). That run is
**FAIL**, not a complete passing regression. Its recorded stages reported
complete cleanup. The successful run used a separate build filesystem and
checkpointed reports; it retained the same test selection, four workers, and
original deadlines. This environment correction did not change compiler or
application behavior.

The result covers this exact tree. Later additive modules retain their own
qualification and are not retroactively counted in these 94 modules or 938
tests. It does not establish whole-project HIA completion, a cold selfhost
compiler route for all modules, hard real-time guarantees, live provider
requests, physical devices, or deployment readiness.
