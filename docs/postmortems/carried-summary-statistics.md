# Bug: Carried path-summary name lookups retain replaced records

- Fix / issue: review R1 of the descendant-count allocation optimization.
- Symptom: after committing an update from `{"v":1}` to `{"v":2}`, keyed path-summary
  reads report a sum of 2 but local-name and QName/level lookups can report 1.
- Trigger: open a writer on a committed resource with path statistics enabled, warm its
  local-name index, update the value, commit, and query the carried summary by name.
- Root cause: record preparation can return a different `PathNode`. `putMapping` published
  it only in the key array. The QName sets still contained the previous instance, and the
  local-name index retained those sets. Rebuilding the summary used to hide this split
  ownership. JAPI-114 requires all lookup routes to observe the same record.
- Why tests missed it: the carried-summary tests compared names, links, reference counts
  and paths through cursor traversal, but never read updated statistics through name lookup.
- Regression test: `PathSummaryAcrossCommitsTest.statisticsLookupsFollowCommittedReplacements`
  asserts sums 1, 2 and 3 from the input values, through keyed, local-name and QName/level
  routes, for continued, borrowed, separately opened and historical readers. Stale objects
  fail the constant oracle even if every lookup route agrees with another stale route.
- Fix: replace the old object in its existing QName set at the key-replacement boundary.
  The local-name index already references that set. Open-addressed sets avoid allocating
  an entry for each replacement. Rename and removal use the explicit name argument; import
  reconciliation continues to remove old identities before publishing new identities.
- Verification: the focused end-of-round run passed all 25 tests: 3 carried-summary cases,
  4 deep-deletion cases, 12 existing deletion cases and 6 carried-summary work-budget cases;
  none skipped. No fail-before run was made in this review round, which permits verification
  only after all edits. Mutation and other pipeline gates remain with the outer executor.
  The initial invocation was stopped when Gradle scheduled unrelated isolated prerequisites;
  the completed invocation used an ignored build-directory init script to set only the
  selected test task's dependencies to `testClasses`:

  ```groovy
  gradle.projectsEvaluated {
      rootProject.project(':sirix-core').tasks.named('test') {
          setDependsOn(['testClasses'])
      }
  }
  ```

  ```sh
  ./gradlew -I build/review/focused.gradle :sirix-core:test \
    --tests io.sirix.index.path.summary.PathSummaryAcrossCommitsTest \
    --tests io.sirix.diff.DeletedPathInUpdateDiffTest \
    --tests io.sirix.diff.DeepDeletedPathInUpdateDiffTest \
    --tests io.sirix.budget.CarriedPathSummaryWorkBudgetTest \
    -PtestHeapMin=256m -PtestHeapMax=2g --console=plain
  ```
- Lesson: [keep every lookup representation coherent](../LESSONS.md#replace-records-in-every-held-lookup).
