# Bug: an update after a commit with an unknown outcome ended in a NullPointerException

- Fix / issue: the commit that adds this file; TXN-705 clause 2.
- Symptom: a query updated a stored JSON document, its commit could not be made durable, and it reported the unknown
  outcome. A second update with the same query context ended in a `NullPointerException` and not in the same report.
- Trigger: `UnknownCommitOutcomeQueryTest` with an engine that reads the updated object before it changes it. The
  engine released so far changed it without a look, and the change itself made the report.
- Root cause: the update asks the writer of the resource for its base revision and for uncommitted changes first.
  Neither question checked the state of the writer, whose pages are released after such a commit.
- Why tests missed it: the test of every use of such a writer lists the operations that change or end it, and no
  question.
- Regression test: `UnknownCommitOutcomeRecoveryTest.theOwnerGetsAReportAndEveryoneElseARefusal` with the question among
  the operations; `UnknownCommitOutcomeQueryTest` for the query (2 of its cases fail on the new engine without the repair).
- Lesson: a question whose answer depends on the last commit belongs to the uses of a writer that report its unknown
  outcome ([lesson](../lessons.d/update-after-unknown-outcome.md)).
