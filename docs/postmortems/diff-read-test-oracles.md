# Bug: diff-read conformance oracles lose work and numeric identity

- Fix / issue: review findings R1, review-1, R2 and R3 on the diff-read test follow-up.
- Symptom: the direct-list assertion rejects permitted recorded-key classification reads;
  successful-call accounting understates cursor work and misjudges cancellation; numeric
  truncation accepts fractional values for integral metadata.
- Trigger: classify an inserted direct child before comparing both endpoint lists; make a failed
  key seek or a following-axis step that climbs ancestors and returns false; serialize `9.9`
  where an assertion expects `9`.
- Root cause: recovery-only work was conflated with all reads on a child key, callback totals
  lacked an independent magnitude check, and the first independent counter mistook successful
  public calls for engine positionings. Numeric assertions discarded precision before comparing.
- Correction: count every attempted cursor move on each reader, retaining side-qualified call
  endpoints. Derive the maximum depth below the document from both endpoint trees outside the
  measured call. Bound observer totals between the call count and that count times depth plus
  two. The purpose partition checks attribution, not magnitude. Bound post-cancellation calls
  times depth plus two by 4,096 reads; the flip itself depends only on proxy calls. Apply the
  recovery-only rule to the old and new direct lists separately, retaining the exact-width,
  hidden-descendant, rendering-purpose and positive recovery checks.
- Observation limit: observer purpose events contain a node key and purpose without revision
  identity. The per-list recovery rule uses those per-key observations without inferring a side.
  The independent proxy observations retain the reader side. The magnitude bracket can reject
  reports outside its endpoints; it does not prove exact accounting or detect every duplicated
  or missing callback inside that bracket.
- Why tests missed it: the feature cases remain deliberately gated until the feature exists;
  the first proxy self-test counted successes and consequently endorsed the wrong unit.
- Regression tests: `CoreDiffReadOracleTest` checks attempted moves individually against a direct
  reader, including failed seeks and a following-axis step that returns false after climbing.
  Its independent side totals and failed-target traces catch success-only counting and merged
  reader identities. Other cases check known endpoint depths, bracket boundaries, repeated
  permitted classification, extra recovery, exact fractions and integral protocol fields.
  These harness checks do not enable the planned feature cases.
- Verification command: compile and format both modules, run the focused core diff-read tests and
  REST `offlineTest` filtered to `DiffRead*Test` and `DiffReadWorkBudgetTest`. The core task's
  unrelated isolated startup/allocation dependencies are excluded for this focused review run.
- Lesson: preserve the identities and units of a requirement in its oracle. An independent
  bracket supports bounds, not exact reconciliation; never claim more than its endpoints prove.
  See [Lessons](../LESSONS.md).
- Vision check: exact historical results and independently bounded work protect the engine's
  results and cost contracts; these test changes introduce no production behavior or default.
- Mutation scope: only test infrastructure and assertions change; production mutation testing
  cannot exercise these test-source helpers. Behavioral harness regressions cover the affected
  assertions, attempted-call measurement and fixture depth oracle directly.
- Verification result: the focused Gradle command passed; both modules' test sources compiled
  and formatting completed. All seven core oracle checks passed, ten planned core cases were
  skipped, and the REST compatibility case passed with 42 planned REST cases skipped.
