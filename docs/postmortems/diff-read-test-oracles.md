# Bug: diff-read conformance oracles lose work and numeric identity

- Fix / issue: review findings R1, R2 and R3 on the diff-read test follow-up.
- Symptom: the direct-list assertion rejects permitted recorded-key classification reads;
  observer under-reporting can certify excessive work or late cancellation; numeric truncation
  accepts fractional values for integral metadata.
- Trigger: classify an inserted direct child before comparing both endpoint lists; omit or
  duplicate observer callbacks; serialize `9.9` where an assertion expects `9`.
- Root cause: recovery-only work was conflated with all reads on a child key, the total and its
  purpose partition shared the same callback source, and numeric assertions discarded precision
  before comparing. The recovery observations also merge the identities of the two revision
  lists, although one node key can occur in both.
- Why tests missed it: the feature cases remain deliberately gated until the feature exists;
  the test harness lacked independent checks of its measurement and comparison oracles.
- Regression test: `CoreDiffReadOracleTest` executes the fixture's numeric and accounting
  assertions with invalid protocol values and incomplete or duplicate reports. It also exercises
  every cursor movement against a separate direct reader and verifies the independent
  successful-positioning count across both revisions. These harness checks do not enable the planned feature cases.
- Lesson: preserve the identities and units of a requirement in its oracle; reconcile observed
  work with a separate measurement before using it as a cancellation or budget bound. See
  [Lessons](../LESSONS.md).
- Vision check: exact historical results and independently bounded work protect the engine's
  results and cost contracts; these test changes introduce no production behavior or default.
- Mutation scope: only test infrastructure and assertions change; production mutation testing
  cannot exercise these test-source helpers. The focused harness regressions reject missing and
  duplicate events and lossy numeric comparisons directly.
- Verification: both modules' test sources compiled and module formatting completed. The focused
  core run passed all five oracle checks and skipped the ten planned feature cases; the focused
  REST run passed the existing plain-read/flat-diff compatibility case with the planned cases
  skipped. The first cursor-counter regression attempted to assume reciprocal traversal behavior;
  its corrected oracle compares the decorator with an independent direct reader instead.
- Unresolved: R1 needs revision-qualified recovery and non-recovery observations to enforce the
  requested limit on each endpoint list independently. Existing node-key-only maps merge both
  revisions, so neither the three original assertions nor a per-list replacement over those maps
  can express that invariant. The observation-contract decision remains pending; R1's assertions
  are unchanged in this round.
