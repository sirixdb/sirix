# Bug: vectors inserted after the commit that created the index were lost

- Fix / issue: `NodeStorageEngineWriter.prepareSecondaryIndexPage`, `VectorPage`; found by the test over
  random histories of the joined 1.0 format, before any release. The fault is older than that format.
- Symptom: a vector index found the vectors of the revision that created it and none of a later
  commit. The commit succeeded.
- Trigger: create a vector index, commit, insert a vector, commit, search for it.
- Root cause: the page with the roots of the vector indexes entered the intent log only when an index
  was created. A later commit hung its new record pages into the page of the former revision, which
  no commit writes. The other index pages are copied into the log at their first change; the vector
  page was not part of that.
- Why tests missed it: the time-travel test asked in the second revision for a vector of the first.
- Regression test: `VectorIndexLaterCommitTest`, for the four versioning types, two indexes and after
  a reopen. It fails before the change with "expected: <3> but was: <2>".
- Lesson: see the fragment `vectors-of-later-commits.md` in [lessons.d](../lessons.d/README.md).
