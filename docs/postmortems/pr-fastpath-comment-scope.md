# Bug: comment cleanup expanded the correctness mutation workload

- Fix / issue: PR #1352; [failed PIT run](https://github.com/sirixdb/sirix/actions/runs/43932263466/job/133530308551).
- Symptom: query mutation analysis timed out with a 790-second remaining share; no complete query verdict was produced.
- Trigger: the documentation commit changed comments in five previously unchanged core sources and `ScaleBenchMain`.
- Root cause: changed-source PIT intentionally selects whole source files. The comments added a core analysis (10 classes, 16 test patterns) and benchmark package discovery, expanding query selection from 21 to 44 patterns. Core consumed approximately 530 seconds of the shared 1,320-second budget.
- Invariant (before repair): comment-only cleanup must not expand this correctness change's mutation workload. This applies to both configuration comments in `ResourceConfiguration`, the `PathNode` field comment, `PathStats` class documentation, `PathSummaryReader.findPathsByLocalName`, `PathSummaryWriter.invalidateStatsForMovedSubtree`, and the `ScaleBenchMain` statistics setup comment.
- Fix: remove only those six Java comment patches from the documentation commit. Retain the updated public Markdown contracts and all functional fixes. Keep selector semantics, mutation thresholds, sampling, test assertions and deadlines unchanged.
- Why earlier checks missed it: documentation review did not inspect the executable selector's final module/test inventory; a comment-only edit still selects all mutants of its source.
- Regression / acceptance checks (specified before repair): execute the existing selector against the resulting worktree diff and compare its emitted module/target/test inventory with the functional parent. The independent oracle is that parent's nine query sources, 71 compiled target classes and 21 test patterns, including the release correctness suite. The hosted artifact supplies the failing expanded inventory. Run the existing Python selector/reporting tests and the complete bounded PIT consumer on the restored inventory; incomplete analysis remains a failure. No source-text assertion is added as a substitute for behavior.
- Path audit before verification: removal changes no executable Java statement, caller, branch, field, signature or state transition. Statistics writers/readers, resource configuration and benchmark startup retain the functional parent's implementation; query admission/refusal, count-wrapped grouping, both pipeline strategies and warm/reopened execution remain in scope.
- Lesson: inspect the final mutation selection after documentation edits; defer incidental Java comment cleanup when it adds unrelated whole-source analysis to a bounded correctness gate. See [Lessons](../LESSONS.md).

## Verification results

- Existing selector/reporting regression suite: 61 tests pass. No new source-string test was added for comment removal.
- The executable selector's resulting inventory matches the functional parent exactly: only `sirix-query`, nine sources, 71 compiled classes and 21 test patterns, with the release correctness contract retained and no missing classes or unmapped sources. The precommit manifest uses the actual worktree diff because the committed head still contains the six removed patches; normal CI selection will use the repaired commit. Evidence: `build/ci-evidence/restored/selection.json` and `inventory.json`.
- `:sirix-query:classes :sirix-query:testClasses` passes. Then the real reporter's `run --seconds 1320 --blocking` passes with the unchanged four-mutant class sample. Gradle completes in 8m25s; PIT's analysis takes 7m49s, including 54 seconds of successful baseline coverage discovery. All seven sampled changed-line mutants are `KILLED`, with zero survivors or uncovered mutants on changed lines.
- Whole-report results are 157 mutants: 39 killed, four timed out, 12 survived and 102 uncovered. The four timeouts and all undetected mutants are on unchanged lines and remain advisory under the existing documented criterion; they are not claimed as killed or repaired. This bounded sampled run is not exhaustive mutation coverage of every changed statement.
- Evidence: `build/ci-evidence/restored/summary.md`, `results.json`, `sirix-query/pitest.log` and `sirix-query/report/mutations.xml`; the original hosted failure is retained under `build/ci-evidence/hosted/`. `git diff --check` passes. Local Gradle daemon heap/workers were bounded through command-line/environment options only; no project or global tool configuration changed.
- Final path audit: all six restored Java files match the functional parent, so their ordinary calls, inputs, branches and error paths are unchanged. No production alias/helper/parameter became unreachable. Public Markdown corrections, prior functional fixes, mutation selection policy, budget assertions and reporting behavior remain intact. Publication and other pipeline phases remain with the outer executor.

## Follow-up: the lane no longer selects a comment-only Java source

The lesson above held while every source in the diff joined the analysis. The pull-request lane
now leaves a Java source whose edits are only comments and white space out of its selection
([CONV-205](../../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope)); a Kotlin
source still counts as changed code. Root cause and evidence of that repair:
[comment-only selection](pr-mutation-comment-only-selection.md).
