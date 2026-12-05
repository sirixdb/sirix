# Bug: diff-read conformance oracles overclaim their measurements

- Fix / issue: review findings R1, review-1, R2 and R3 on the diff-read test follow-up.
- Symptom: the work assertions rejected permitted classification reads, recovery on both
  revisions and compliant cancellation; numeric truncation accepted fractions for integral fields.
- Trigger: recover the same three retained keys once in each revision, giving six recovery
  positions; classify an inserted direct child before comparing endpoint lists; try a failed
  child/sibling step; stop after 4,032 additional single-position moves on a depth-two fixture;
  seek an absent key or follow past the last leaf of `[0,[1]]`, climbing three records before
  returning false while the successful-call counter stays unchanged.
- Root cause: total direct-child reads were confused with recovery-only work, merged purpose
  counters were treated as revision-qualified, and successful or attempted public cursor calls
  were treated as exact engine work or converted into upper estimates. Failed axis steps may
  perform no positioning; successful steps may perform more than one. The depth multiplier
  rejected compliant cancellation. Numeric assertions discarded precision before comparing.
- Correction: recovery assertions now enforce the per-list, per-side reuse rule of
  [REST-309 clause 3](../../spec/REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read),
  retaining the aggregate bound as an additional check. Parent restoration is excluded from the
  direct-child totals. Exact old/new widths, purpose restrictions, hidden-descendant checks,
  no rendering below collapse, the positive recovery control and the empty recovery set for stored
  counts remain asserted.
  The successful-public-call floor was the honest interim claim while independent positioning
  measurement was deferred. This pull request replaces that floor with
  `EngineWorkCounters.LIFECYCLE_DOCUMENT_VISITS`, supplied by `ReplayWorkDiagnostics` at the
  shared cursor/storage boundary. A capture surrounds only the serializer call, excluding
  database/session/reader setup and oracle walks; the observer total must equal it exactly.
  Cancellation flips after an engine-counted document-positioning threshold and bounds the actual
  further positionings by 4,096, preserving the uncancelled control, reader usability, file checks
  and the following complete response. All capturing classes are `@Isolated` because the counters
  are process-global.
- Observation limits: feature conformance remains gated pending implementation; its evidence
  status is recorded in
  [REST-309's gap note](../../spec/REST-api.md#rest-309--work-response-size-and-allocation-budgets-of-the-diff-read).
- Why tests missed it: the feature cases remain deliberately gated until the feature exists;
  earlier harness self-tests endorsed unsupported equality, per-side purpose limits and a
  worst-case depth estimate rather than the claims their measurements could support.
- Regression tests: `CoreDiffReadOracleTest` accepts six recovery positions over three retained
  keys in two lists, rejects aggregate excess with equal and unequal widths, and checks the
  exact independent reconciliation, rejecting both observer under-reporting and over-reporting.
  Once the observation named the revision of each positioning, two further self-tests cover the
  claim deferred here: that the
  side accounting needs every attributed positioning to name one of the two compared revisions,
  and that the per-side bound separates a compliant three-and-three split of those same six
  positions from a four-and-two one, which no side-free count can tell apart. Its proxy self-test
  compares every movement with a separate direct reader and counts successes. Engine captures independently
  establish three document positionings for a failed following-axis step (the inner array, root
  array and document root), zero for a missing sibling and one for an absent-key seek, in both
  revisions of `[0,[1]]`. The successful-call counter increases by zero in each case. This enabled
  regression demonstrates the work the interim floor could not measure. Exact numeric regressions
  remain enabled.
  These harness checks do not enable the planned feature cases.
- Earlier verification command: compile and format both modules, run focused core diff-read tests and
  REST `offlineTest` filtered to `DiffRead*Test` and `DiffReadWorkBudgetTest`. Exclude the core
  task's unrelated isolated startup/allocation dependencies for this focused review run.
- Lesson: preserve the identities and units of a requirement in its oracle. Use a successful
  public call count only as a floor while exact measurement is unavailable; defer stronger proof
  rather than inventing an allocation of merged events. See [Lessons](../LESSONS.md). The deferred
  per-side recovery claim was asserted in this pull request once the observation carried the
  revision. The independent engine counter replaces the interim floor in the same pull request,
  making exact accounting and actual cancellation deltas assertable without a product-code change.
- Vision check: exact historical results and honestly stated cost evidence protect the engine's
  results and cost contracts; these test changes introduce no production behavior or default.
- Mutation scope: only test infrastructure, assertions and evidence notes change; production
  mutation testing cannot exercise test-source helpers. Behavioral harness regressions cover
  aggregate and per-side recovery, side accounting, exact engine reconciliation, cursor
  transparency and exact numeric checks.
- Earlier verification result (before independent engine measurement): the focused Gradle command
  passed; both modules' test sources compiled and formatting completed. All six core oracle checks passed, ten planned core cases were
  skipped, and the REST compatibility case passed with 42 planned REST cases skipped.
- Independent-measurement verification: the focused core test task passed with
  `--tests 'io.sirix.service.json.serialize.CoreDiffRead*Test' -Dsirix.workBudget.print=true`,
  excluding the unrelated isolated startup/allocation dependencies as above. All eight enabled
  oracle cases passed; all ten planned feature cases remained skipped. In each of revisions 1
  and 2, both `LIFECYCLE_DOCUMENT_VISITS` and `REPLAY_RECORD_VISITS` measured 3 for the failed
  following step, 0 for the missing sibling and 1 for the absent-key seek. These results validate
  the independent instrument and harness assertions, not the still-gated feature implementation.
