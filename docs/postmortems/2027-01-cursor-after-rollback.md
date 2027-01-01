# Bug: after a rollback the cursor stood on a node that no longer existed

- **Fix/issue:** no public issue. Requirement: [TXN-401](../../spec/TXN-transactions-durability.md#txn-401--rollback-state).
- **Symptom:** A program inserted a subtree, rolled back and loaded a document. The load ran without an end, or it
  succeeded and stored nodes below a node that the revision does not have. Other calls answered with the kind and
  the value of the discarded node.
- **Trigger:** The cursor stands on a node that only the discarded revision has, which is the normal place after an
  insertion, and the transaction goes back: `rollback()`, also after a commit or an automatic commit that failed.
  After `truncateTo` the writer did not go back at all: it still held the removed revision.
- **Root cause:** The rollback moves the cursor to the key it had and did not look at the answer. `moveTo` returns
  false for a missing node and leaves the key and the old binding in place. The API documentation did not say where
  the cursor stands, so nobody asked. The bulk load took the cursor for a node and looked for siblings and parents
  from there. The truncation had been written for its internal caller, which rolled back by itself.
- **Why tests missed it:** The rollback tests moved the cursor to the document node before they read, which hides the
  place where the rollback leaves it.
- **Fix:** The rollback goes to the document node when the restored revision lacks the node. `NodeTrx.truncateTo`
  rolls back in the same exclusive scope, so that a commit by time cannot come between. A device failure during that
  way back is a failure of the truncation (TXN-705 clause 1): the writer refuses every write until the reopen. Every insertion of a subtree asks once whether the cursor
  stands on a node, and fails at once if it does not. That is one record lookup per call, not per node.
- **Regression test:** `RollbackCursorConformanceTest` takes every way back, XML and JSON, and reads through the
  cursor without moving it; all 38 cases failed before. Its last cases remove the record under the cursor and start
  every kind of load there.
- **Lesson:** A call that returns false to say "not there" needs a reader. Say in the contract where a cursor stands
  after each call that changes the revision, and test it there, before any `moveTo`.
