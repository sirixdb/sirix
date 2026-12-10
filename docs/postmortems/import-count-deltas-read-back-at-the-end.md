# Bug: An import in the stores' default mode read every container back from storage to store its count

- Fix / issue: descendant counts, step 2 (TXN-907); `AbstractNodeTrxImpl.flushIntermediateAsyncEpoch`
  stores the counts an epoch collected before that epoch's pages are written out. The defect was
  introduced and fixed on the branch of this change and was in no release.
- Symptom: A JSON import through the query store (`jn:store`, `jn:load`) on a resource with
  descendant counts and without node hashes, which is the default, got slower with its size out of
  proportion: at its end it read one record back from storage for every container it had imported,
  and each such read decodes a whole record page. An import of 5,000 small objects read 8,704
  records back, one of 20,000 objects 38,912; on a resource without counts the figure is 0. An XML
  import in a transaction of the same mode did the same. The memory held for the collected deltas
  grew with the import as well. The results were exact. In the query module's test task
  `PinnedTrieProjectionSpillColdReopenTest.globalAndSetMaintenanceStayCorrectAcrossHistory` took
  about two and a half minutes for each of its four parameters on a development machine, nearly
  all of it in that final step (ten of ten thread samples), and the CI job that runs the task was
  cancelled at its 45-minute limit with only this task unfinished; on main the whole job takes 15
  to 22 minutes.
- Trigger: `session.beginNodeTrx(512, AfterCommitState.KEEP_OPEN_ASYNC_FLUSH)` on a resource with
  `descendantCounts` true and `hashKind` NONE, then `insertSubtreeAsFirstChild` of a text with
  more than a few thousand containers. This is what `BasicJsonDBStore.beginImportTrx` opens.
- Root cause: An import opens one count bracket around the whole shredder run, so that the path
  nodes it creates store their counts together. In a transaction with an auto-commit threshold the
  import also maintains document counts per insert, and inside a bracket a reported delta is
  collected instead of applied. A commit inside the bracket applies what was collected, because a
  published revision must hold exact counts. The async-flush mode does not commit at its
  threshold: it rotates a storage epoch, which writes the intent log out and publishes nothing,
  and the rotation applied nothing. The deltas of the whole import therefore stayed collected
  until the bracket closed, by which time the pages of all but the last epoch had left the intent
  log, and storing the counts started by reading each container to find its parent.
- Why tests missed it: The count tests check stored counts, and those were right. The count work
  budgets covered single operations and, for imports, how often a count is stored; none ran an
  import long enough to rotate an epoch in the async-flush mode, and the import budgets of TXN-907
  clause 4 belong to step 3. Locally the query test task had last run in full on an earlier head.
  On the pull request the task was first run by CI on the head that failed, because the branch
  had been in conflict with main and a conflicting pull request runs no workflow.
- Regression test: `AsyncFlushImportCountWorkBudgetTest.importReadsNoRecordBackForItsCount`, JSON
  and XML, 5,000 and 20,000 objects.
  `./gradlew :sirix-core:test --tests 'io.sirix.budget.AsyncFlushImportCountWorkBudgetTest'`.
  With the fix the import reads 0 records back; with the one statement removed both cases fail on
  8,704 records read back where the budget is exactly 0. Its positive control reads 512 records
  of an early page through the same writer and sees 512. With the fix the query test named above
  takes about 20 seconds for each parameter on the same machine, and the query module's test task
  finishes.
- Lesson: Work collected until the end of an operation needs a bound when the operation can
  outgrow the intent log: apply it at every point that writes pages out, not only at the points
  that publish a revision. A new default belongs in a work budget for the default import mode
  before it is pushed, and the test tasks of every module that imports run on the head that is
  pushed. See [LESSONS.md](../LESSONS.md).
