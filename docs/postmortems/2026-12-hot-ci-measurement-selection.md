# Bug: HOT CI measured compiler work and omitted descent behavior tests

- Fix / issue: PR #1692, CI run 52071358772.
- Symptom: all three core shards failed the same paired allocation comparison (21,432 bytes
  beside a committed neighbour versus 21,248 beside a logged one). PIT reported three uncovered
  mutants in `DescentScratch.keyAlreadyPresent`.
- Trigger: the short, changing-put workload ran with a top-tier compiler despite requiring exact
  equality between its arms. The mutation selector chose tests named for the changed class but
  omitted `HOTDescentAnalysisTest`, whose name does not match it.
- Root cause: blocking compilation finishes a request but does not prevent its one-off allocations
  from landing in a measured arm. The compiler mechanism is documented in
  [the allocation-window write-up](2026-12-loader-budget-compile-request-strings.md); the CI log
  does not carry allocation stacks. The paired test passed locally in both the former fork and
  the no-top-tier fork, consistent with a configuration-dependent failure. Separately, the descent
  analysis API's present/absent contract had behavior tests, but no explicit mutation association.
- Why tests missed it: the allocation suite checked only the counters, not its compiler lane;
  the mutation lane selected a different set of tests from the normal test task.
- Regression test: `HotWriterLeafRetentionAllocationBudgetTest` now checks the actual JVM lane
  before its three existing allocation behaviors. Run with
  `./gradlew :sirix-core:zeroAllocationBudgetTest --tests io.sirix.budget.HotWriterLeafRetentionAllocationBudgetTest`.
  The existing `HOTDescentAnalysisTest` checks present and absent keys through the public analysis
  API, using the leaf's keys as the independent oracle; its association covers both API overloads
  and nested scratch logic. Focused PIT killed all three previously uncovered mutants (zero
  uncovered). With the old compiler setting restored temporarily, the runtime lane assertion
  failed at `TieredStopAtLevel=4`; the same suite passed with the corrected setting of 1.
- Lesson: compare paired allocation arms without unrelated compiler work, and associate existing
  behavior tests when public API names differ from their implementation class. See
  [Lessons](../LESSONS.md) and the fragment below.
