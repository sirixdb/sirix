# Bug: a path summary counted the records of a removed revision

- Fix / issue: finding 10 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate).
- Symptom: after `truncateTo` and a new commit, the path summary of a revision had wrong reference
  counts, or paths that its document does not have. After opening the store again it was right.
- Trigger: insert a row twice (revisions 2 and 3), read the summary of revision 2, truncate to
  revision 1, insert a row with another name. The summary of the new revision 2 shows the old name.
- Root cause: summaries are cached by resource and revision number, and a truncation gives the
  numbers out again. `BufferManagerImpl.clearCachesForResource` dropped the pages and, since an
  earlier repair, the names; it left the summaries. Dropping them is not enough either. A thread that
  had read the pages of a summary put it into the cache after the truncation had emptied it.
- Repair: a truncation drops the summaries of the resource (`60cd898f1`), and the key of a summary
  carries the cache identity of its reader, which ends with the truncation (`b0e5a9e80`, finding 1).
  This finding added only tests.
- Why tests missed it: the model test of `revertTo` met the same fault with names and cleared every
  cache after a truncation. The test of the path summary histories had no truncation among its steps
  and said so. The report that an old summary differs from one read after a reopen was noted and left
  for later twice.
- Regression test: `PathSummaryAfterTruncationPropertyTest` fails on the code before `60cd898f1`
  with a history of four steps. `TruncationAgainstOpeningReaderTest` has two cases with a reader that
  is stopped behind a page of the summary; the one with a closed session fails on `80103e384`, where
  the summaries were already dropped.
- Siblings: every cache with a revision number in its key was looked at for finding 1; see
  [the page loaded late](2026-12-late-load-after-truncate.md).
- Lesson: see [LESSONS.md](../LESSONS.md): put `truncateTo` among the steps of a random history.
