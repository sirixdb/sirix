# Bug: a replayed revision left the elements of a renamed array under their old path in a CAS index

- Fix / issue: found while the import of an export was tested (#1624, FMT-603); fixed in the shared
  replay, `JsonNodeTrxImpl.replayReclassifiedValues`.
- Symptom: a history is copied revision by revision into a resource with a CAS index over all paths.
  In the copy, a lookup of `/[]/b/[]` for a value misses the elements of an array that was renamed
  from `a` to `b`; a lookup of `/[]/a/[]` finds them. The document itself is right, and the source
  resource answers right.
- Trigger: `[{"a":["x"]},{"a":[],"b":[]}]`, a CAS index without paths, rename the first `a` to `b`,
  replay both revisions with `importRevision`. The new name has to have a class in the path summary
  already: otherwise the class is renamed in place and its key stays.
- Root cause: a CAS key begins with the path class of the value. The elements of an array have no
  class of their own, they count under the class of the array. The rename changes the record of the
  array only, so the delta of the revision holds no element, and the replay moved the index entries of
  the records in the delta. It looked further for unchanged descendants only when an index filters by
  path (`replayAdditionalIndexKeys`), where a rename changes what belongs to the index, not for an
  index over all paths, where it changes the key.
- Why tests missed it: the generated replay histories compare the entries of an unfiltered CAS index
  by class, but a rename in them always takes a name that is new (`renamed-<sequence>`), which keeps
  the class.
- Fix: the values under an array whose class changes are taken out of the indexes and the path
  statistics under the old class and added under the new one.
- Regression test: `JsonIdentityReclassifiedValueTest`, which fails on the code before with
  `expected: <[4]> but was: <[]>`. `HistoryTransferPropertyTest` covers it with random histories.
- Lesson: a delta names the records that changed. Whatever is derived from a record and its
  surroundings can change without it, so ask for each derived key which other records it reads. See
  [LESSONS.md](../LESSONS.md).
