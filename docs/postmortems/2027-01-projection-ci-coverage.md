# Bug: nondeterministic fault replay and omitted query mutation coverage

- Symptom: the macOS failed-write sweep sometimes could not reach a baseline operation;
  the projection query mutation lane left changed behavior and work limits undetected.
- Trigger: opening a JSON derived resource schedules maintenance before the fixture pauses it;
  deterministic live-writer examples shared a jqwik class with randomized exploration, and cached-shape
  work assertions shared a class excluded for its clean-JVM allocation measurements.
- Root cause: baseline and replay could arm faults at different derived frontiers. Mutation
  selection did not include several existing comparison and grouping behavior tests.
- Invariants: settle the same derived frontier before arming either trace; deterministic behavior
  and work checks must be executable by the mutation lane independently of allocation measurement.
- Fix: drain the paused fixture before arming. Expose fixed live-writer histories in a separate
  JUnit class, while retaining randomized exploration and its existing selection. Move cursor/transaction work
  assertions out of the clean-JVM allocation class and associate existing comparison/grouping suites.
  Express the two distinct-count argument forms in one predicate, retaining both fallbacks; verify
  an ordinary bound-document count against the independently known single-item result, one. Inspect
  the distinct-count argument only for live writers, where its fallback is needed. Resolve the
  interned anonymous array child by its exact path-summary key; the writer admits at most one
  such child for each parent. Verify a group refusal records its decline and returns null.
- Regression: `FailedWriteConformanceTest` still requires every baseline operation to fire and
  checks committed revisions after each fault; `RootArrayGateWorkBudgetTest` retains the existing
  counter bounds and records JVM exception events to reject swallowed index failures during valid
  compound predicates, with an intentional bounds failure as a positive control. Fixed query cases
  compare document results/errors, exact source counts, SPI refusal signals and decline counters.
- Verification: focused Gradle tests; the changed-source PIT lane verifies the final repair on CI.
- Lesson: [keep fault frontiers and mutation discovery deterministic](../LESSONS.md).
