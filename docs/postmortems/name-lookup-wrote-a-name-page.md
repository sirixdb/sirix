# Bug: a lookup of a name wrote a name page

- Fix / issue: commit 4c7015359; found while the pages of commits were counted for the [value page](../VALUE_PAGE.md).
- Symptom: a commit of a resource with a projection wrote a name page of about 170 bytes although no name had
  changed. So did a commit of any resource whose transaction had looked a name up before. Nothing was wrong
  in the answers; the commit was larger and wrote one page more than it needed.
- Trigger: a JSON resource with a projection; change one number and commit. The count of written pages names a
  name page.
- Root cause: `NodeStorageEngineWriter.getName`, `getRawName` and `keyForName` got the name page from the method that
  prepares it for a change. That method puts a copy into the transaction log, and a commit writes every page in the
  log. "Read in a write transaction" and "change" were one operation.
- Why tests missed it: the work budgets bounded the pages that a commit reads and the bytes of whole
  histories. None said which kinds of pages a commit of a given change may write.
- Regression test:
  [ValuePageStoreConformanceTest](../../bundles/sirix-core/src/test/java/io/sirix/access/trx/page/ValuePageStoreConformanceTest.java)
  `aCommitOfAStoreWithAProjectionWritesANamePageExactlyIfItAddsAName`; it failed before the fix.
  [ValuePageWorkBudgetTest](../../bundles/sirix-core/src/test/java/io/sirix/budget/ValuePageWorkBudgetTest.java) bounds the pages by
  kind for commits with names, values, both and neither.
- Lesson: [count the pages of a commit by kind](../LESSONS.md); the fragment is `docs/lessons.d/pages-of-a-commit-by-kind.md`.
