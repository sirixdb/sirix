# Bug: A failed XML subtree import left its half-written records committable

- Fix / issue: descendant counts, step 2 (TXN-308); `XmlNodeTrxImpl.insertSubtree` marks the
  transaction rollback-only and restores bulk-insertion mode when the import fails, as
  `JsonNodeTrxImpl.insertSubtreeInternal` already did.
- Symptom: When `insertSubtreeAsFirstChild`, `insertSubtreeAsRightSibling` or
  `insertSubtreeAsLeftSibling` on an XML resource failed part-way, the records the shredder had
  already written stayed in the transaction and the transaction stayed committable. A caller that
  caught the import failure and committed published a revision whose ancestor counts were short by
  the records written before the failure and, with `hashKind` ROLLING, whose ancestor hashes did
  not cover them. Bulk-insertion mode also stayed switched on for the rest of the transaction, so
  every later ordinary insert and remove on that writer skipped per-insert maintenance too — and a
  rollback does not clear it, because `reInstantiate` carries the flag across deliberately.
- Trigger: `insertSubtreeAsFirstChild(XmlShredder.createStringReader("<i><j>z</j>"))` — a text
  whose `i` is never closed — in a transaction from `beginNodeTrx()`, then `commit()`. The reader
  accepts `i`, `j` and `z`, the shredder writes them, and the missing end tag then fails the import.
- Root cause: The import switches per-insert hash and count maintenance off and makes up for it in
  one pass after the shredder returns. That pass is the only thing that counts the imported records,
  so the window between switching the mode on and running the pass must not survive a failure. The
  method had no catch at all: `nodeHashing.setBulkInsert(false)` stood only on the success path and
  the enclosing `finally` only released the lock, so a failure skipped the pass, left the mode on and
  marked nothing. The JSON import had closed the same window with `markBulkInsertFailure` and a
  `finally`; two other operations in the XML writer, `moveSubtreeToFirstChild` and `remove`, had the
  catch as well. Only the XML import was missed.
- Why tests missed it: Every XML import test imported a well-formed text, so no test ever reached
  the failure path. The tests that do assert the rollback-only rule, `RemovalFailureRollbackTest`
  and `AbstractNodeTrxImplTest`, cover removal rather than import, and the import tests
  (`SubtreeImportPositionCountTest`, `XmlAutoCommitMoveAndImportTest`) only assert success. A
  deferred-work path needs a test for the failure between the deferral and the work.
- Regression test: `XmlImportFailureRollbackTest.anImportThatFailsPartWayCommitsNothing`, over
  NO_COUNTS, COUNTS_NONE and COUNTS_ROLLING and over the first-child and right-sibling positions.
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.XmlImportFailureRollbackTest'`.
  Without the fix all six cases fail: the commit after the failed import succeeds instead of being
  refused.
- Lesson: An operation that switches a mode on and defers the work that mode skips must mark the
  transaction rollback-only when it fails before that work runs, and must restore the mode in a
  `finally`. When one writer gains such handling, check every sibling operation in the other writer
  for the same window. See [LESSONS.md](../LESSONS.md).
