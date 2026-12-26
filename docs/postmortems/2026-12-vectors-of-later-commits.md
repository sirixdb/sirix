# Bug: vectors inserted after the commit that created the index were lost

- Fix / issue: `NodeStorageEngineWriter.prepareSecondaryIndexPage` and the copy constructor of `VectorPage`;
  found by a test over random histories with every kind of index. The second cause was found by random
  histories with several vector indexes. The releases 1.0.0-beta3 to 1.0.0-beta7 have both.
- Symptom: a vector index found the vectors of the revision that created it and none of a later
  commit. A deletion in a later commit was lost as well. The commits succeeded.
- Trigger: create a vector index, commit, insert a vector, commit, search for it.
- Root cause: the page with the roots of the vector indexes entered the intent log only when an index
  was created. A later commit hung its new record pages into the page of the former revision, which
  no commit writes. The other index pages are copied into the log at their first change; the vector
  page was not part of that.
- Second root cause: the page stores one highest key and one tree height per index number, by position
  from 0, but wrote only as many as there are indexes. With the numbers 2 and 9 it wrote the positions 0
  and 1. The next insert into such an index took the key of the index description and replaced it, and an
  index that had grown by a level in its first commit could not be read. `VectorPage` now counts up to the
  highest number. The bytes of a page without gaps stay the same, and the reader is unchanged.
- Resources written before the fix: vectors that were lost can be inserted again, and the index is complete
  then. An index that was stored without its highest key refuses a further vector instead of losing its
  description; its vectors need an index with another number.
- Why tests missed it: the time-travel test asked in the second revision for a vector of the first.
- Regression test: `VectorIndexLaterCommitTest`: the four versioning types, six indexes, a reopen, a
  deletion, a revert, a rollback, an index that grows by a level, index numbers with gaps, and
  the refusal. The runs before and after the change are in the [evidence](../../.github/evidence/vectors-of-later-commits.json).
- Lesson: see the fragment `vectors-of-later-commits.md` in [lessons.d](../lessons.d/README.md).
