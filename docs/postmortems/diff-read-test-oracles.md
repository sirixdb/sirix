# Bug: diff-read conformance oracles overclaim their measurements

- Fix / issue: review findings R1, review-1, R2 and R3 on the diff-read test follow-up.
- Symptom: the work assertions rejected permitted classification reads, recovery on both
  revisions and compliant cancellation; numeric truncation accepted fractions for integral fields.
- Trigger: recover the same three retained keys once in each revision, giving six recovery
  positions; classify an inserted direct child before comparing endpoint lists; try a failed
  child/sibling step; stop after 4,032 additional single-position moves on a depth-two fixture.
- Root cause: total direct-child reads were confused with recovery-only work, merged purpose
  counters were treated as revision-qualified, and successful or attempted public cursor calls
  were treated as exact engine work or converted into upper estimates. Failed axis steps may
  perform no positioning; successful steps may perform more than one. The depth multiplier
  rejected compliant cancellation. Numeric assertions discarded precision before comparing.
- Correction: recovery positions on the union of the two direct lists are bounded by the sum of
  their independently enumerated lengths. Parent restoration is excluded from that sum. Exact
  old/new widths, purpose restrictions, hidden-descendant checks, no rendering below collapse,
  the positive recovery control and the empty recovery set for stored counts remain asserted.
  The proxy counts successful moves only. Its count is a floor on reported reads, never an
  equality or an upper bound. Cancellation uses observed reads for both the flip and the
  4,096-read interval, preserving uncancelled controls and stopped-work comparisons in both
  observed reads and successful moves, file checks and the following complete response.
- Observation limits: the authoritative evidence gaps for recovery reuse, exact accounting and
  cancellation are recorded in
  [REST-309's gap note](../../spec/REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read).
- Why tests missed it: the feature cases remain deliberately gated until the feature exists;
  earlier harness self-tests endorsed unsupported equality, per-side purpose limits and a
  worst-case depth estimate rather than the claims their measurements could support.
- Regression tests: `CoreDiffReadOracleTest` accepts six recovery positions over three retained
  keys in two lists, rejects aggregate excess with equal and unequal widths, and checks the
  successful-call floor without imposing an upper estimate. Once the observation named the
  revision of each positioning, two further self-tests cover the claim deferred here: that the
  side accounting needs every attributed positioning to name one of the two compared revisions,
  and that the per-side bound separates a compliant three-and-three split of those same six
  positions from a four-and-two one, which no side-free count can tell apart. Its proxy self-test compares every
  movement with a separate direct reader and counts successes, including unchanged counts for
  failed seeks and failed following-axis steps. Exact numeric regressions remain enabled.
  These harness checks do not enable the planned feature cases.
- Verification command: compile and format both modules, run focused core diff-read tests and
  REST `offlineTest` filtered to `DiffRead*Test` and `DiffReadWorkBudgetTest`. Exclude the core
  task's unrelated isolated startup/allocation dependencies for this focused review run.
- Lesson: preserve the identities and units of a requirement in its oracle. Use a successful
  public call count only as a floor; defer stronger proof when observations lack the necessary
  identity instead of inventing an allocation of merged events. See [Lessons](../LESSONS.md).
  The deferred per-side recovery claim was asserted in this pull request once the observation
  carried the revision, which is what deferring rather than guessing made possible.
- Vision check: exact historical results and honestly stated cost evidence protect the engine's
  results and cost contracts; these test changes introduce no production behavior or default.
- Mutation scope: only test infrastructure, assertions and evidence notes change; production
  mutation testing cannot exercise test-source helpers. Behavioral harness regressions cover
  aggregate and per-side recovery, the side accounting, the successful-call floor, cursor
  transparency and exact numeric checks.
- Verification result: the focused Gradle command passed; both modules' test sources compiled
  and formatting completed. All six core oracle checks passed, ten planned core cases were
  skipped, and the REST compatibility case passed with 42 planned REST cases skipped.
