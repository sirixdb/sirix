# Bug: internal multi-resource commit left successful participants committed

- Fix / issue: branch `fm/sirix-two-crash-recovery-tests`, found by reading
  `TransactionImpl.commit` during the two-crash review.
- Symptom: when a participant other than the first failed to commit, every earlier participant
  kept its new revision. Expected: each is compensated to its own pre-commit head
  ([JAPI-108](../../spec/JAPI-java-api.md#japi-108--resource-local-transaction-scope)).
- Trigger: three participants, a pre-commit hook vetoes the second or the last one.
- Root cause: two defects. The loop advanced its counter after the failing iteration, so the
  `i < size` guard skipped compensation entirely when the last participant failed. When the guard
  did run, it truncated to `getRevisionNumber() - 1`. After a commit, a writer's revision number
  already names the next revision, so that target was the revision just committed, which made the
  truncation a no-op.
- Why tests missed it: the coordinator had no test. `Database.beginTransaction` is unsupported, so
  only internal callers reach it.
- Regression test: `TransactionImplTest.vetoRestoresEveryResourceToItsOwnHead` failed for vetoes at
  participants 2 and 3 on unchanged main (`expected: <1> but was: <2>`) and passes for all three
  after the fix.
- Fix: capture each participant's head before any commit, record the failure index explicitly, roll
  back the failed and unattempted participants, and truncate every committed one to its captured
  head.
- Lesson: compute compensation targets before the operation that moves them, and bound the undo
  range by the recorded failure index, not by a loop counter. See [Lessons](../LESSONS.md).
