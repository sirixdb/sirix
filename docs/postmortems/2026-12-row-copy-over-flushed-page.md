# Bug: rows were refused by a page that already had their slots

- Fix / issue: in the branch that made the writer choose rows, after commit `e3ade4c4f` which brought it; never released.
- Symptom: a transaction that flushed pages in the middle and then changed them again failed with
  `IllegalArgumentException: Page N has some of the wanted slots`. No wrong byte was stored or read.
- Trigger: a flush within a transaction (`KEEP_OPEN_ASYNC_FLUSH`) that stores a page as rows, and a later change of a record of the
  same page in the same transaction. `DIFFERENTIAL`, `INCREMENTAL` and `SLIDING_SNAPSHOT`; not `FULL`, which has no older fragments.
- Root cause: `KeyValueLeafPage.copyRows` was written for the first change of a page, where the target is empty, and refused
  anything else. `VersioningType.combineOwnedRecordPagesForModification` uses the same path twice more: it lays the page that this
  transaction flushed over the older fragments, and there the slots exist, are marked for preservation, or name an overflow page. The slot by slot copy that the
  rows replaced had silently replaced all of these.
- Why tests missed it: the tests of the copy were derived from the caller that the change had in mind, and one of them even
  required the refusal. The random histories commit but never flush within a transaction. The writer tests flushed, but only new pages.
- Regression test: `RowFormWritersConformanceTest.aPageThatIsFlushedAndChangedAgainHasEveryChange` and
  `RowCopyConformanceTest.whatAPageHasInTheWantedSlotsIsReplaced`, which compares with the copy slot by slot. Both fail before the fix.
- Lesson: [LESSONS](../LESSONS.md) ("A faster path refused what the slow one replaced").
