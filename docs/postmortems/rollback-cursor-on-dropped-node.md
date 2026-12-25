# Bug: A rollback left the cursor on a node it had dropped

- Fix / issue: found while reviewing [#1680](https://github.com/sirixdb/sirix/pull/1680);
  [JAPI-114](../../spec/JAPI-java-api.md#japi-114--deweyid-of-a-cursor-position), clause 1, and
  [JAPI-105](../../spec/JAPI-java-api.md#japi-105--cursor-movement-failure).
- Symptom: After `rollback()` with the cursor on a node inserted since the last commit, `getNodeKey()`
  still named that node, and every other getter read the page of the transaction that was gone.
- Trigger: insert a node, `rollback()`, read the cursor.
- Root cause: The rollback moves the cursor back to its node key in the new storage engine and ignored
  the result. A move that fails leaves the cursor as it was, here bound to a released page.
- Fix: the cursor goes to the document node when the node does not exist any more.
- Why tests missed it: They moved the cursor explicitly after a rollback. A released page keeps its
  bytes until the frame is used again, so a stale read looked right.
- Regression test: `CursorDeweyIdTest.aRollbackLeavesTheCursorOnANodeOfTheRevisionItContinuesFrom`, for
  XML and JSON; both cases fail before the fix.
- Lesson: see [LESSONS.md](../LESSONS.md).
