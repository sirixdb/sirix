# Bug: a timed commit after a truncation makes the resource unreadable

- Fix / issue: found while the repairs for 1.0 were joined; the commit that adds this file
- Symptom: `truncateTo` returns, the caller goes on to roll back, and later the resource cannot be opened: "Corrupt or
  missing revisions record for revision 2". No call has failed before.
- Trigger: a transaction with a timed commit (`beginNodeTrx(1, MILLISECONDS)`), a truncation, and a tick between its return
  and the rollback. An explicit `commit()` in its place did the same at once.
- Root cause: after a truncation the transaction still stands on the removed revision and has its number. A commit writes
  the record of that revision plus one, behind records that are gone, and publishes it. The API asked the caller to
  roll back "without committing through it", but only the documentation held that, and the timer does not read it. Both callers
  take the lock of the transaction, which orders them and does not help: the truncation gives it back when it returns.
- Why tests missed it: every truncation test used a writer without a timer, and rolled back or closed at once.
- Regression test: `WriterAfterTruncationTest` (JSON and XML, all versioning types, 10 of 10 cases fail before and pass after) and
  `CloseTruncateCommitInterlockTest.aCloseAtAnyMomentEndsAndLeavesOneHistory` with timed commits.
- Lesson: [A state that only the next call may leave has to be held by the code](../lessons.d/timed-commit-after-truncate.md)
