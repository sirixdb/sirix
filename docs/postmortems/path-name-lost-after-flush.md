# Bug: a path node lost its name when a flushed record was read back

- Fix / issue: the commit that adds this file; no issue. Requirement
  [TXN-911](../../spec/TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write).
- Symptom: an insert, a rename or a move fails with `ClassCastException: DeletedNode cannot be cast to PathNode` in
  `PathSummaryWriter.getPathNodeKey`. The transaction can only be rolled back. Nothing wrong is stored: a commit
  between the removal and the insert builds the lookup again.
- Trigger: one transaction that writes pages before its commit, as a large one does by itself, or one with
  `KEEP_OPEN_ASYNC_FLUSH`. In a JSON resource: insert the member `f`, flush, insert the member `h` before it, remove `f`,
  insert `f` again. Found by the histories of FMT-273, seed 5, `DIFFERENTIAL` with 8 revisions, after they had learned to flush. It
  happens on `2e59ba5c` too, and with every page in the slotted form, so the row form has no part in it.
- Root cause: the writer keeps the path nodes in memory with their names. A record that is read back from its page has only the keys of the name.
  A new sibling changes the link of its neighbour: the writer reads that record for the change and puts it in the place of the node it
  knew, so the name is lost. This does no harm as long as the dictionary has the name. The removal of the last `f` takes the
  name out of the dictionary first and removes the path node after that. The entry (parent, name, kind) of the child lookup
  was then removed under an empty name, so `f` still led to the removed path node. Without a flush the record comes from the log of
  the transaction, name included; a name that an earlier commit stored is still found.
- Fix: `PathSummaryReader.putMapping` hands the known name on to the record that takes the place of a path node, if both have the
  same name keys.
- Why tests missed it: `PathSummaryEditScriptPropertyTest` had commits but no flush among its steps. With one it still found
  nothing, because its check after each step reads every name, and the writer remembers a name that was read.
- Regression test: `PathSummaryRenameRemoveTest.insertAMemberAgainThatWasFlushedAndRemoved` fails before and passes after.
  `PathSummaryEditScriptPropertyTest` now flushes, and checks half of its scripts only at the end; with
  `-Dsirix.pathSummaryProperty.maxSteps=20` it failed before within 100 scripts, on a rename.
- Main has the same repair since #1727, which was made independently.
- Lesson: see [LESSONS](../LESSONS.md); its text is in `docs/lessons.d/path-name-lost-after-flush.md`.
