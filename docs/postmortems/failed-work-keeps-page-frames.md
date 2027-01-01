# Bug: failed imports and repeated commits kept page frames

- Fix / issue: found by the full core suite, with a count of the frames in use after each test; no issue.
- Symptom: page frames stayed in use for the life of the process, with every transaction closed and every cache empty. A
  failed parallel JSON import kept the unfinished pages of each chunk that failed, 64 KiB or more each time. A commit
  that failed after it had written pages and was then repeated kept 64 KiB for each record page it had written: 2.5 MiB
  after one run of the regression test. A server that refuses many documents, or repeats commits
  on a failing disk, loses its pool step by step. No answer and no stored byte was wrong.
- Trigger: (1) `ParallelBulkJsonImporter` with text that cannot be stored (half a surrogate pair) or malformed JSON.
  (2) A page write or the flush at the end of the first commit phase fails, and the same transaction calls `commit()`
  again without a rollback. Automatic commits in the background do that by themselves.
- Root cause: a page must have one owner at every moment. (1) The pages of a chunk belong to its builder until the build
  ends, and the code that cleans up after a failure knew only finished builds. (2) The commit closes each page as soon as
  it is written. A repeated commit prepared all pages of the log again, the closed ones too. Preparing gave a closed page
  a new, empty frame, and closing a page a second time does nothing, so nobody returned it.
- Why tests missed it: the tests of failed imports and failed commits look at revisions, answers and the next commit. None
  counted frames. `FailedPageWriteRetryTest` rolled back after each failure and never repeated the commit.
- Regression test: `FailedImportMemoryTest` (the four parallel cases failed before, the other routes passed) and
  `FailedPageWriteRetryTest.theSameCommitSucceedsTheSecondTime` (failed before for all four versioning types). Run
  `./gradlew :sirix-core:test --tests '*FailedImportMemoryTest' --tests '*FailedPageWriteRetryTest'`.
- Lesson: a test of a failure also asks for the memory back; see
  [the fragment](../lessons.d/failed-work-returns-its-frames.md).
