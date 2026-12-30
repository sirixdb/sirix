# Bug: a scan could count rows that a newer fragment had removed

- Fix / issue: the commit that adds this file. The fault was never on main.
- Symptom: `RowLanes` said that all rows of a page are live, and gave each group the number of rows of another group. A scan would have
  counted removed rows and read values from the lanes of the wrong rows. Found by a test of pages, not in a store.
- Trigger: a page that is put together of one fragment of rows and a newer slotted one, whose first rows are all removed or replaced, with
  at least two shapes. In addition the sum of the records has to be equal, for example three rows of a shape with 4 records and one row
  with 2, of which the first row of the larger shape is gone: 10 records are left, and one large row with three small ones has 10 as well.
  Seed 19161 of `RowLanesConformanceTest.aFieldOfAPageWithPackedColumns` had such a page.
- Root cause: a merge numbers the shapes of a page by the rows that are left, and keeps for each one which shape of its body it is
  (`RowPage.shapeInBody`). `RowLanes.takeAllRows` counts the rows of each group by the codes of the body, which have the numbers of the
  body. It asked whether the page has one body, and took that for a page that was never merged. The comparison of the sum behind it,
  which finds rows that are gone, compared a sum of exchanged numbers, and it mostly differs but does not have to.
- Repair: the merge says whether the shapes got the numbers of the only body that is left (`RowPageOpener.hasShapesAsInBody`). It then stores no
  table of other numbers, as for a page that was never merged, and `takeAllRows` counts by the codes only for such a page.
- Why tests missed it: the property test makes such pages by chance, and needs an exchanged order and an equal sum at once. It ran
  several times without one: 1,000 tries a run, and the failing run found one at try 802.
- Regression test: `RowLanesConformanceTest.rowsBelowRemovedRecordsAreNotCounted` goes through all orders of five rows of two shapes with all
  sizes from one to five fields and all numbers of removed rows. It fails without the repair and passes with it.
- Lesson: an equal sum proves that nothing is missing only if the parts were named rightly before, see [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
