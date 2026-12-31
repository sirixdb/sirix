# Bug: a copied history looks a name up under the wrong key

- Fix / issue: found while the export of a history (#1725) was brought onto the storage base; the copy
  from an open source had the same fault before.
- Symptom: a store has the fields `Aa` and `BB`, whose hashes are equal. `Aa` is removed. In the source
  a lookup of `BB` gives its key 2113, in a copy of the history 2112. A scan that is
  compiled for the name reads the records of key 2112 and finds none:
  `count(for $r in … where $r.BB gt 3 return $r)` is 0 in the copy and 1 in the source. The next commit
  that writes `BB` gives it a second key.
- Trigger: `[{"Aa":1},{"BB":2}]`, remove `Aa` in the same or a later commit, then copy the history with
  `JsonResourceCopy` or by export and import. Also a revert that brings back a name whose key another
  name took in between.
- Root cause: since FMT-503 the dictionary keeps the entry of a removed name with the count 0 while the
  next key is taken, because the walk for a name behind it goes over it. The replay removed the names
  of all changed nodes and counted the new ones. It built the dictionary from the nodes alone, and no
  node carries a removed name. Which entries are kept depends on the edits inside the commits, which a
  replay of committed revisions does not see.
- Why tests missed it: the comparisons went from each node to its name key and count, and those are
  right. None asked for the key of a name, and none wrote to the copy and the source alike.
- Regression test: `CopiedNamesConformanceTest` (8 of 8 cases fail before, on both ways of copying);
  `HistoryTransferQueryTest#aFieldBehindARemovedNameIsFoundInTheCopy` (0 instead of 1 before);
  `SameAnswers` asks every random history for the keys of its names; `PlainReader` walks to every name
  with nothing but the export; `DamagedExportConformanceTest#aKeptNameThatIsNoneIsRefused`.
- Lesson: [LESSONS](../LESSONS.md), fragment `docs/lessons.d/copied-history-names.md`.
