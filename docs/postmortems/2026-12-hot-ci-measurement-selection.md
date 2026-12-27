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
- Regression test: `ZeroAllocationBudgetTest` checks the actual JVM lane in the same fork as
  the three existing `HotWriterLeafRetentionAllocationBudgetTest` allocation behaviors. Run with
  `./gradlew :sirix-core:zeroAllocationBudgetTest --tests io.sirix.budget.HotWriterLeafRetentionAllocationBudgetTest`.
  The existing `HOTDescentAnalysisTest` checks present and absent keys through the public analysis
  API, using the leaf's keys as the independent oracle; its association covers both API overloads
  and nested scratch logic. Focused PIT killed all three previously uncovered mutants (zero
  uncovered). With the old compiler setting restored temporarily, the runtime lane assertion
  failed at `TieredStopAtLevel=4`; the same suite passed with the corrected setting of 1.
- Follow-up CI run 52077723498: a Javadoc wrap failed `spotlessJavaCheck`, and the six
  fail-before entries predated the build and test changes. Re-recording reproduced a further
  blocker: copying the head's tests onto the base also copied a redundant `@BeforeAll` lane
  assertion into the older dictionary-allocation fork, which still has a top tier. All six
  proofs returned `no-result` before their selected behavior tests ran. Remove that duplicate
  assertion; the shared `ZeroAllocationBudgetTest` still enforces the head fork's lane, and
  the allocation behaviors can run on both versions. Apply the formatter before recording
  evidence again. The executable regression checks are `:sirix-core:spotlessJavaCheck` and
  the six entries' two-arm runs through `.github/scripts/fail_before.py` against
  `cc942d754f6410d76b255261c07084428ec41ce6`, followed by `evidence_manifest.py check`.
  The earlier checks missed this because they exercised only the head's new fork and did not
  refresh the proofs after changing the build. No product logic or allocation bound changes.
  Verification on `ac07168001588e716cb965f0ddeb89e21e8393b1`: the formatter check passed;
  all six proofs were `proven`, with 508 passing head cases and 318 failing base cases.
  The recorder wrote the results into `.github/evidence/hot-unchanged-pages.json`.
- Lesson: compare paired allocation arms without unrelated compiler work, and associate existing
  behavior tests when public API names differ from their implementation class. See
  [Lessons](../LESSONS.md) and the fragment below.
