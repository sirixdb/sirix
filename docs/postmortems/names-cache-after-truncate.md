# Bug: after a truncate a node had the name of the discarded revision

- Fix / issue: `BufferManagerImpl.clearCachesForResource` and `clearCachesForDatabase`; found by the
  property over reverts, truncations and reopened writers of the history after a revert, whose test
  had cleared every cache after a truncation to get past it. The fault is older than the 1.0 format.
- Symptom: the name of a node, read at a revision that a commit had written after `truncateTo`, was
  empty or the name another node had in the removed revision. No stored byte was wrong; a new
  process answered correctly.
- Trigger: revision 1 holds an empty object; revision 2 adds the member `first` and is read;
  `truncateTo(1)`; a commit adds the member `second` as revision 2. In the same process the member
  of revision 2 has no name.
- Root cause: the names of a revision are kept by database, resource, revision number and
  dictionary. A truncate dropped the pages of the resource and what is derived from them, and not
  the names. The next commit took the freed revision number, and its readers found the dictionary of
  the removed revision under their key.
- Why tests missed it: tests of truncate compare values and index entries, or reopen the database
  first. The one test that read names after a truncation in one process cleared all caches there and
  said so in a comment, without a record of the fault.
- Regression test: `NamesReissuedRevisionTest`; without the change the second member has no name.
  `RevertReplayModelPropertyTest` runs its truncations without the clearing again.
- The same change drops the names of a database that is removed, for a database made again under
  the same id.
- Lesson: see the fragment `names-cache-after-truncate.md` in
  [lessons.d](../lessons.d/README.md).
