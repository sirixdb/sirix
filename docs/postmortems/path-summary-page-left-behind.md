# Bug: a reader asserts that the path summary page it has left is still open

- Fix / issue: this commit
- Symptom: with assertions on, a read transaction fails with an `AssertionError` in
  `NodeStorageEngineReader.setMostRecentlyReadRecordPage` when it goes from one page of the path summary to another.
  Without assertions, as in production, nothing happens: no wrong page is read, and nothing is stored.
- Trigger: a path summary of more than one page, a reader that leaves one of these pages, an eviction of that page, and a
  second reader that loads it again before the first reader goes on. Found by the loss search of 2 January 2027, kind
  "readers beside the writer" on row form resources (seeds 82018000 and 82018001); in the code since January 2026, on main
  as well, and the form of the document pages plays no part.
- Root cause: the reader asked the cache for the page it had left and took any answer for the same page in memory. It had
  given back its guard, so the page may be evicted and closed, and the cache may hold another copy under the same
  reference. The look-up served this assertion and a debug line only.
- Why tests missed it: path summaries of tests have less than 1,024 paths as a rule, so a reader never changes the page, and
  no test evicted a page that a reader had just left.
- Regression test: `RecordPageGuardOwnershipTest.aPathSummaryPageLeftBehindMayBeEvictedAndLoadedAgain`; fails with the same
  `AssertionError` before, passes after.
- Lesson: [LESSONS](../LESSONS.md): state nothing about a page without holding its guard.
