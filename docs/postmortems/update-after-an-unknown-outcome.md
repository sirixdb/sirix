# Bug: an update after a commit with an unknown outcome ended in a NullPointerException

- Fix / issue: the commit that adds this file.
- Symptom: the commit of an updating query failed with `CommitOutcomeUnknownException`. The next update of the same query
  context ended in a `NullPointerException` instead of the same report ([TXN-705] clause 2).
- Trigger: a second JSON update on a resource whose writer is terminal because a durability barrier failed.
- Root cause: since updates of an older revision keep each other, an update asks the writer for its base revision and for
  uncommitted changes before it changes anything. Only changes looked at the state of the writer; its pages are released
  after such a commit, and the base revision is read from one of them.
- Why tests missed it: they did not, `UnknownCommitOutcomeQueryTest` failed after the change that introduced it.
- Regression test: `UnknownCommitOutcomeRecoveryTest.theQuestionForUncommittedChangesReportsTheUnknownOutcome` and
  `UnknownCommitOutcomeQueryTest` (both failed before).
- Lesson: a question to a writer can need a healthy writer, too
  ([lesson](../lessons.d/update-after-an-unknown-outcome.md)).

[TXN-705]: ../../spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry
