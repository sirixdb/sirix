# Bug: store API CI used the old PUT status in multipart setup

- Fix / issue: PR #1527; run 46483934084 at 6a7b68004d751eadb381190d8d409bc270fa8bd0.
- Symptom: two multipart test cases failed with expected 200, actual 201. REST PIT
  consequently aborted its baseline and measured no mutants.
- Trigger: `MultipartResourceUploadTest.anUploadOfAnExistingNameReplacesThatResourceAlone`
  creates `doc` and `keep` through single-resource PUT before issuing its multipart POST.
- Root cause: the setup assertion retained PUT's old status. REST-217 requires 201 when
  PUT creates a resource and 200 when it replaces one, for both JSON and XML. The failing
  assertion at line 111 checks the creating PUT, not the subsequent multipart response.
  REST-101 names bundled OpenAPI as normative, and that contract declares 201 for multipart POST; its existing assertions
  already check that status, including re-upload. REST-210 now states this scope explicitly.
  No multipart outcome plumbing is missing.
- Why tests missed it: main's new multipart suite brought its setup expectation across the
  branch's independently specified PUT status change. The same incorrect setup also failed
  PIT's unmutated coverage baseline, so the module error was not a mutation-tool failure.
- Regression: retain the HTTP integration suite's content, fresh-history, unrelated-resource
  and cleanup assertions, correcting only its setup's creation status to REST-217's 201.
  The downloaded CI test and PIT logs reproduce the before-fix failures.
- Lesson: [route-specific setup and recovery witnesses](../lessons.d/store-api-ci-contracts.md).

## TXN-405 evidence review

Invariant: publication and restoration preserve the recorded source/companion family, release
cached state under relocated paths, and remove completed records. This applies to live publish,
rollback, recorded staging replay and superseded-only restoration, independently of old/new
companion presence and across FILE_CHANNEL and MEMORY_MAPPED caches.

The core artifact had six survivors and four uncovered mutants. Their individual resolutions
are listed by original method, instruction index and description (all in LocalDatabase):

| Method / index | Original mutation | Contract-based resolution |
|---|---|---|
| completeResourceReplacement / 111 | omit rollback target record removal | The existing paired-publication failure test now checks the persisted record immediately after rollback, before reopen can clean it. |
| reconcileReplacementCompanions / 23 | omit target companion reconciliation | Split-move cases require no displaced superseded history; replay retention cases also require zero displaced metadata owners. The latter detect this mutation in the final report. |
| reconcileResourceCompanion / 97 | omit displaced-path retirement | New replay retention cases warm real metadata through IOStorage and require zero owners under the displaced path in both file backends. |
| reconcileResourceCompanion / 105 | omit destination retirement | Remove the redundant call: every caller next moves or removes that source family, which retires the destination before any reader is admitted. |
| recoverInterruptedReplacements / 137 | omit restored-source reconciliation | New cases require the old companion UUID/history at either rename endpoint and refuse restoration when the recorded companion is missing; the same refusal is checked for staged publication. |
| recoverInterruptedReplacements / 174 | negate orphan-name predicate | Remove the unreachable orphan fallback. |
| recoverInterruptedReplacements / 177 | negate derived-name predicate (uncovered) | Remove the same fallback. |
| recoverInterruptedReplacements / 187 | change suffix-length subtraction (uncovered) | Remove the same fallback. |
| recoverInterruptedReplacements / 195 | negate absent-source predicate (uncovered) | Remove the same fallback. |
| recoverInterruptedReplacements / 200 | omit orphan removal (uncovered) | Remove the same fallback. |

These are requirement-derived oracles, not source-text checks: submitted content and old
companion UUID/history come from the fixtures; zero retained owners and removal of the persisted
publication record come from TXN-405. Wrong-family restoration, cached state retained under a
retired path, or a rollback record left until the next open violate those contracts.

The orphan fallback cannot be reached by a legal publish: a companion moves before its source,
but its recorded owner remains at one endpoint until reconciliation reunites them. Superseded
cleanup removes the companion before the source. It therefore cannot leave a companion with no
source at either endpoint. Arbitrary malformed directories are not an additional recovery state.

After removal, every reconciliation caller was retraced: staged and current-target replay goes
through completeResourceReplacement then moveResource; displaced superseded history is removed
through removeResourceDirectory; superseded-only restoration goes through moveResource.
Those operations retire the destination family before access. If reconciliation or relocation
fails during database-open recovery, no handle is admitted. Live publication starts with complete
pairs; its existing rollback still restores both members or refuses subsequent access.

Vision check: the correction preserves the approved fresh-history replacement contract and
strengthens evidence that derived history follows its owner. No default, workflow, timeout,
retry or additional recovery state is introduced. The macOS cancellation remains unresolved.

## REST disposition review

The completed REST run measured 105 mutants instead of aborting its baseline: 70 killed,
five timed out, 30 survived, and none uncovered. Its disposition check exposed nine obsolete
records and three current compiler-only survivors without records. Removed the nine obsolete
records, re-confirmed the two retained path/name assertions, corrected the path assertion's
argument (it guards `dbFile`, not the opened database), and recorded three exact equivalents:
the validated database-name argument, the configuration builder's non-null result, and the
private fresh-`runBlocking` writer's initial `Unit` check. Their arguments are per identity in
`.github/mutation-dispositions.toml`; no criterion, runner setting or workflow changed.

The enclosing `withContext` block needed a different resolution. Its old entry asserted that no
cancelled parent could reach its initial check, but this scope inherits cancellation.
[Kotlin's public contract](https://kotlinlang.org/api/kotlinx.coroutines/kotlinx-coroutines-core/kotlinx.coroutines/with-context.html)
requires cancellation before the block starts to prevent its execution. The new
`cancellationBeforeTheImportWorkerEntersWritesNoResource` cases use the public
`ThreadContextElement` hook to cancel deterministically at worker entry, then assert the caller's
cancellation and zero imported resources, with completed database preparation as a positive
control. Both JSON and XML pass. An unrestricted single-class PIT run removes this exact initial
check (instruction 12) and the JSON case kills it. Withdrew that false equivalence entry rather
than re-confirming it. Import and cleanup behavior remains protected by the existing guard.

## Local verification

- `:sirix-rest-api:offlineTest --tests io.sirix.rest.crud.MultipartResourceUploadTest`:
  55 cases passed, including both formerly failing creating-PUT setup cases and both cancellation cases. The REST task's
  initial 53-case result is in `build/ci-round10/touched-tests-offline.log`; that combined
  invocation later failed on the initial restoration fixture, corrected before the final core
  run. The expanded 55-case suite passed in `build/ci-round10/rest-cancellation-tests.log` and
  both focused PIT baselines, including the final creation-authorized identity.
- `:sirix-core:test` selecting `io.sirix.access.ResourceReplacementTest` and
  `io.sirix.budget.ResourceReplacementRetirementWorkBudgetTest`: 136 replacement and 16
  retirement-budget cases passed, with the test task's required allocation/startup dependencies.
  Final log: `build/ci-round10/core-tests-after.log`.
- Commands used the supplied absolute `heavy.sh`, two Gradle workers, a 2 GiB daemon,
  and the repository's existing `testHeapMin=256m` / `testHeapMax=1536m` overrides.
- The Docker-backed REST `test` task failed in `composeUp`, before test execution; its
  configured failure cleanup stopped the test Keycloak container. No further Docker operations
  were attempted. The existing offline HTTP lane provides the REST verdict above.
- Scoped core PIT completed: 204/204 detected (203 killed and one timed out), with zero
  survivors and zero uncovered mutants. The four retained reported calls are killed by the
  rollback-record, replay-retention and missing-companion tests; the other two survivors and
  all four uncovered mutants belonged to removed code. No core dispositions were added.
- REST PIT completed as described above; its measured report and census are retained under
  `build/ci-round10/local-mutation/sirix-rest-api`. Production sources did not change after that
  measurement. The final dispositions command re-read both complete module reports/censuses
  against the corrected file and exited 0: 74 valid entries, zero errors and no failing entries.
  Output: `build/ci-round10/dispositions-final.txt`. The initial `results.json` deliberately
  preserves the before-review disposition verdict; the final checker output is the re-judgement.
- The unrestricted cancellation counterfactual is in
  `build/ci-round10/cancellation-pit/full-report/mutations.xml`, with its passing baseline and
  run completion in `pitest-full.log`. Only this generated class was expanded beyond changed lines.

The macOS timeout remains unresolved and unverified. No workflow was edited and no remote
check was rerun, accepted, skipped or ignored in this phase.
