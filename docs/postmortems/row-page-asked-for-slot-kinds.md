# Bug: a query over row pages failed with "no slot directory on ROW_PAGE"

- Fix / issue: the commit before the one that adds this file. The fault came with the join of two branches and was never
  on main.
- Symptom: `SirixCorruptionException: Page at offset N ... cannot be read: UnsupportedOperationException: no slot directory
  on ROW_PAGE`. The store is sound.
- Trigger: a resource without checks of the checksums on reads, a page of rows, and a query that asks for the summary of
  the page's texts.
- Root cause: without checksums a reader takes the first bytes of a page and then only the columns it wants. The rule for
  conditions (QRY-208) also takes the kinds of the values from these bytes. It did so before it looked whether the page
  has columns at all. A page of rows has none, and no slot directory. The branch with the rule knew one form of pages,
  the branch with the rows did not know the rule, and git saw no conflict.
- Why tests missed it: both branches were green. The test of the rule wrote records that the writer now stores as
  rows, and failed in the first full run after the join.
- Regression test: `ValueKindsOnReadTest.aPageOfRowsIsReadWhole` for every way a page comes to a reader; two of the five
  fail without the fix.
- Lesson: see [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
