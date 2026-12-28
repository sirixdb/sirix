# Bug: XML rename computed an unused hash

- Fix / issue: PR #1727, follow-up to the TXN-912 full-page write repair.
- Symptom: the previous timing probe reproduced a +2.91% XML rename increase
  with hashes disabled, above its 1.39% measured noise. Rolling hashes were unchanged
  (-0.25%, noise 1.52%); the earlier report's rolling increase did not reproduce.
- Trigger: repeated `RollingHashMoveBenchmark.xmlRenameElement` calls on a file-backed
  database, retaining the original probe's preceding move fixtures.
- Root cause: `setName` computed the old node hash unconditionally, although NONE makes
  `beginRenameHashes` discard it. The write-safety checks exposed a latency regression
  on a path already paying for hash serialization and hashing with no consumer. Removing
  that dead work recovers budget without weakening the write-safety checks.
- Fix: skip the old own-hash computation for NONE. Keep the existing computation for
  enabled hashing and preserve every full-page and growing-frame recovery check.
- Why tests missed it: previous budgets covered hash maintenance's buffer, not the
  separate transaction buffer used to compute the rename's old hash. Functional name
  readback cannot detect unused hash work.
- Regression: TXN-912 now explicitly bounds a rename without hashes to zero own-hash
  computations. `XmlHashRefreshWorkBudgetTest.aRenameWithoutHashesComputesNoHash` derives
  its zero bound from the absence of hash state and verifies requested qualified-name
  readback before commit and after reopening. It fails on the original code with one
  computation and passes with the fix. Its counter observes the executable hash-buffer
  boundary, not source text. An implementation that computes and discards a hash fails.
- Other focused checks: the full-page namespace/prefix rename, both growing-page rename
  hash variants, and the complete XML hash-refresh work-budget class. The initial focused
  Gradle run also passed its wired allocation checks. No bound was widened.
- Timing method: baseline six production classes from `04dfa0b9`, target dependencies
  and unchanged `RollingHashMoveBenchmark` fixtures; original probe's five operations
  with NONE and ROLLING, 100,000 warmups and 100,000 measured round trips per series.
  Alternating fresh JVM pairs, `-Xbatch -Xms1g -Xmx1g`, CPU affinity 0-11, GraalVM 25.0.3,
  shared developer host. Judge the two rename series only: minimum ten, maximum twenty
  pairs, stop when both centered sign-randomization noise thresholds are at most 3%.
  Use the author's noise threshold criterion without the project's 4% regression floor.
- Vision check: preserves complete immutable revisions while removing unused per-write
  work; no new default or acceptance rule.
- Lesson: count the pre-mutation hash computation as well as maintenance; see
  [LESSONS.md](../LESSONS.md).

## Verification limits and retained measurements

The final source was compiled with `javac --enable-preview --release 25` against the
Gradle test runtime classpath and exercised through JUnit Platform's launcher. The
full-page rename (one case), growing-page rename (two cases), and XML hash-refresh
work budgets (33 cases, including the new regression) all passed, exit 0. The
unconditional-computation counterfactual fails the new budget, exit 1. Inverting
the mode condition also fails that budget. The existing
`XmlHashedDiffSubtreeAggregateTest.aRecordRenamedBackHasTheHashesItHadBefore`
also passes all three record-kind cases with the final code; forcing the old hash
to zero in every mode fails all three. Thus both removal of the NONE guard and
removal of enabled-mode hashing are detected by behavior/work-budget tests.

**Latency acceptance remains unresolved.** The final paired campaign was stopped
(exit 143) when sampled host load reached 20.33, exceeding the original campaign's
load admission limit of 20. No final latency verdict is claimed; the no-measurable-
slowdown intent still requires a quiet-host replay. Disposable timing children
were stopped before cleanup. Earlier experimental guard edits were discarded;
only skipping the unused NONE hash remains in production.

The completed original-code reproduction used ten accepted alternating pairs and
stopped at its first permitted precision decision. Raw rename measurements below
are ns per round trip (two writes); baseline is 04dfa0b9, original is c0ac5f5.
Odd pairs ran baseline first, even pairs original first.

| Pair | Baseline NONE | Original NONE | Baseline ROLLING | Original ROLLING |
| --- | ---: | ---: | ---: | ---: |
| 1 | 4902.78 | 5163.85 | 6247.04 | 6064.60 |
| 2 | 4953.94 | 4968.27 | 6252.38 | 6135.39 |
| 3 | 4924.35 | 5119.14 | 6344.90 | 6144.57 |
| 4 | 5019.69 | 5060.65 | 6121.81 | 6355.14 |
| 5 | 4876.77 | 5040.55 | 6044.01 | 6125.70 |
| 6 | 4935.96 | 5059.98 | 6118.44 | 6111.85 |
| 7 | 4915.71 | 5233.78 | 6108.42 | 6191.09 |
| 8 | 4902.84 | 5054.59 | 6107.36 | 6149.75 |
| 9 | 4958.38 | 4991.78 | 6125.25 | 6075.68 |
| 10 | 4859.63 | 4993.43 | 6283.22 | 6245.57 |
