# Bug: an import whose commit failed kept the resource closed to writers

- Fix / issue: the commit that adds this file; requirement
  [JAPI-118](../../spec/JAPI-java-api.md#japi-118--a-new-version-in-one-call), rule 3.
- Symptom: after `JsonNewVersion.store` or `jn:import` failed while it committed, for example on a full disk,
  every later write to the resource was refused because a write transaction was still open. Nothing was
  stored wrong. Only closing the session helped, and the caller never held the transaction.
- Trigger: any failure of a commit before its revision is durable.
- Root cause: the import commits when `JsonFMSE` is closed and then closes the transaction. A failed commit
  keeps its changes, on purpose, so that a caller can try again, and `close` refuses a transaction with
  changes, on purpose, so that none are lost in silence. The import let `close` run into that refusal. The
  transaction stayed open, and the second exception was only attached to the first.
- Fix: whoever opened the transaction ends it. After a failure the import rolls back and then closes.
- Neighbours: a failure in the middle of the edits was handled already, because `JsonFMSE` rolls back there.
  `xn:import` has the same structure and the same fault; the XML import is rewritten in another change.
- Why tests missed it: the tests made calls that are refused before a transaction exists. No test let the
  storage fail below a call that owns its transaction.
- Regression test: `JsonNewVersionFailureTest`. Without the fix `theCallAfterAFailedCommitWorks` fails at all
  three points of the commit with "no write transaction stays open".
  `./gradlew :sirix-core:test --tests '*JsonNewVersionFailureTest'`
- Lesson: a method that opens a write transaction for its caller needs a test in which the commit fails and
  the next call works ([lessons](../LESSONS.md)).
