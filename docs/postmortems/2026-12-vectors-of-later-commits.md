# Bug: vectors inserted after the commit that created the index were lost

- Fix / issue: `NodeStorageEngineWriter.prepareSecondaryIndexPage` and the copy constructor of `VectorPage`;
  found by a test over random histories with every kind of index, before any release.
- Symptom: a vector index found the vectors of the revision that created it and none of a later
  commit. A deletion in a later commit was lost as well. The commits succeeded.
- Trigger: create a vector index, commit, insert a vector, commit, search for it.
- Root cause: the page with the roots of the vector indexes entered the intent log only when an index
  was created. A later commit hung its new record pages into the page of the former revision, which
  no commit writes. The other index pages are copied into the log at their first change; the vector
  page was not part of that.
- Why tests missed it: the time-travel test asked in the second revision for a vector of the first.
- Regression test: `VectorIndexLaterCommitTest`: the four versioning types, six indexes, a reopen, a
  deletion, a revert, a rollback and an index that grows by a level. The runs before and after the change
  are in the [evidence](../../.github/evidence/vectors-of-later-commits.json).
- Lesson: see the fragment `vectors-of-later-commits.md` in [lessons.d](../lessons.d/README.md).
