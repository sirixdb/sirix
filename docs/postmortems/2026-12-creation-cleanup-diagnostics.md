# Bug: failed-creation cleanup diagnostics were not asserted

- Fix / issue: PR #1709, CI run 52693717116.
- Symptom: the combined mutation verdict found unobserved changes to staged-database removal and failure diagnostics in staged imports, command-line shredders and query creation rollback. Parts 3 and 5 also exceeded their 2,400-second execution budgets; those incomplete results are not passing evidence.
- Trigger: an uncertain staging or creation commit followed by successful or failed cleanup.
- Root cause: integration tests asserted the top-level outcome but did not require the original failure to remain attached after successful removal, or exercise the staged import's failed-removal result directly.
- Why tests missed it: clearing the uncertainty and preserving its diagnostic details are separate observable obligations. Asserting only the cause chain missed the suppressed details; asserting the import's target contents missed the staging database's lifecycle.
- Regression tests: `StagedDatabaseTest` checks actual name reuse after removal, unchanged stages after ordinary failure, and failure identity plus cleanup details after denied removal. `UnknownOutcomeOfAnImporterTest#aRemovedTargetRetainsTheOriginalFailureAsDetail` checks the shredder's returned failure and removed target. `CreationRollbackTest` checks both query error translations for completed and incomplete rollback. The oracle is TXN-705 clause 5 and the cleanup methods' documented diagnostic contract; dropping removal, the original report, the cleanup failure or the returned report violates it.
- Lesson: [assert outcome and diagnostic retention separately](../lessons.d/creation-cleanup-assertions.md), collected into [LESSONS.md](../LESSONS.md).

## Verification

The focused core PIT invocation targets `StagedDatabase` and `ShredderTarget`, using
`StagedDatabaseTest` and `UnknownOutcomeOfAnImporterTest` as its test selection. All five
undetected mutations from the CI report in these classes are killed, including both
staged-removal failure exits. All seven mutations of `StagedDatabase` are killed. The
full-class core run generates 22 mutations and kills 17; the other five concern shredder
branches outside this focused selection, so this is not a full PR verdict.

The CI timeouts remain incomplete evidence. No budget or acceptance criterion is widened
by this test correction, and the cancelled macOS job still needs a provider verdict.

The focused query PIT invocation targets `CreationRollback`, using `CreationRollbackTest`.
All ten mutations are killed. Both query translations are exercised with direct and wrapped
uncertainty reports, after successful and failed cleanup. Together the focused reports detect
all seven undetected cleanup mutations reported by the original CI verdict.

Normal test command:

```sh
./gradlew :sirix-core:test --tests io.sirix.diff.service.StagedDatabaseTest --tests io.sirix.service.UnknownOutcomeOfAnImporterTest :sirix-query:test --tests io.sirix.query.CreationRollbackTest
```

Focused mutation runs use the [documented Gradle PIT command](../VERIFICATION.md#pr-mutation-testing),
with the target classes and test selections above and no mutation sampling or changed-line filter.

The normal command passed all 20 selected cases (3 staged cleanup, 9 importer, 8 query
rollback), along with its prerequisite startup, lifetime and allocation suites. Both core
and query `spotlessJavaCheck` tasks passed. Local logs and downloaded CI reports are retained
under ignored `build/ci-investigation/`.
