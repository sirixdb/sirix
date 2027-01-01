# Bug: a record page of another place answered as the right one

- Fix / issue: finding S4 of the
  [format audit](../FORMAT_FREEZE_AUDIT.md#2-should-be-changed-before-the-freeze); repaired by
  [FMT-245](../../spec/FMT-disk-format.md#fmt-245--the-head-of-a-record-page).
- Symptom: a reference that led to another intact record page of the same store gave the records of that page.
  Unknown header flags, structural flag `0x40` and a region kind that was there twice were accepted.
- Trigger: a damaged or misplaced reference whose checksum belongs to the page it leads to, or checksums that are
  switched off.
- Root cause: each page repeats its key, revision and index type, but the readers only decoded these fields. The
  comparison was left to the checksum, which proves that the bytes are the written ones and not that they
  belong here.
- Why tests missed it: damage tests changed bytes of a page. None put a valid page where another one belongs, and none
  set the bits that the format does not assign.
- Regression test: `RecordPageHeadConformanceTest`; all 9 cases fail before the change.
- Lesson: compare a page that names itself with the request; see [LESSONS](../LESSONS.md).
