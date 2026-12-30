# Bug: a page of rows kept its rows when it was reset for another page

- Fix / issue: the commit that adds this file. The fault was never on main and no released code could reach it: only tests call
  `KeyValueLeafPage.reset()`.
- Symptom: after `reset()` a page that had been stored as rows still answered with its old records. If its slotted form had been made
  before, it answered with none of them, but still said that it holds rows.
- Trigger: `reset()` on a page of rows.
- Root cause: `reset()` clears each field of the page by name. The row form added `rowLeaf` and `readableRows`, which `close()` learned to
  release and `reset()` did not.
- Repair: both use one method, `releaseRows()`. In `reset()` it stands behind the check for readers, because the memory of the rows goes back.
- `RowPage` itself is made anew for each page. Only its memory is used again. The tests of `RowLeafConformanceTest`
  fill frames with other bytes before they read pages, so an answer that depends on what the page before left there would be seen.
- Why tests missed it: the tests of `reset()` are older than the row form and use slotted pages only. The storage base had the same gap with
  the checksums of older fragments; its review led here.
- Regression test: `RowLeafConformanceTest.aPageThatIsUsedAgainHasNoneOfItsRows`, for pages with and without a slotted form.
- Lesson: see [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
