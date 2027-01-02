# Bug: a scan could read the dictionary of a page in the form of the page in front

- Fix / issue: the commit that adds this file. The fault was never on main.
- Symptom: a count of different texts could take the texts of a page from wrong places, or end with an `IndexOutOfBoundsException`. Found by a
  test of pages, not in a store.
- Trigger: one scan reads a lane of a page whose column is packed (FMT-278) and then asks another page, whose column of the path has a plain
  dictionary, for all of its texts at once; or the other way round.
- Root cause: a `RowLanes` holds what describes the lane it stands on: `body`, `texts`, `where` and `packed`, the last one derived from
  `where`. `dictionaryOfPath` came later than the others and set the first three by itself. So it read the new page's dictionary with the
  flag of the lane that was read last, on whatever page that was.
- Repair: one method sets all four, and everything that goes to a dictionary without its rows calls it (`RowLanes.toDictionary`).
- Why tests missed it: the property tests ask each page for its texts and for its lanes, but the pages of one try have mostly the same form,
  and the lane that was read last was of the same column. A view that goes from page to page, as each query has one, was not tested.
- Regression test: `RowLanesConformanceTest.thePageInFrontDoesNotChangeTheTextsOfTheNext` takes 3,000 pages with columns of every form through the
  same views. It fails without the repair and passes with it.
- Lesson: state that is kept from page to page needs a test that goes from page to page, see [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
