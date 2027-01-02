# Bug: a removed name gave another name two keys

- Fix / issue: finding S6 of the
  [format audit](../FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze); repaired by
  [FMT-503](../../spec/FMT-disk-format.md#fmt-503--the-entry-of-a-removed-name).
- Symptom: a document held the name `BB` with the keys 2113 and 2112. A lookup by name found the records with one of
  the two keys.
- Trigger: `Aa` and `BB` have the same Java hash, 2112. Insert both, remove every `Aa`, insert `BB` again.
- Root cause: a key is the first free one from the hash on, but a removal freed its key without regard to names
  that had been placed behind it. The walk then ended at the gap. The code named the limitation and left it open because
  a mark had to be part of the stored dictionary; the stored count of 0 is such a mark.
- Why tests missed it: tests with equal hashes only inserted names, and tests that removed names used names with
  different hashes.
- Regression test: `RemovedNameStoreConformanceTest`, `RemovedNameSlotPropertyTest`; both fail before the change.
- Lesson: a removal from a probe chain needs a mark; see [LESSONS](../LESSONS.md).
