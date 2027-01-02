# Bug: a writer read a record out of a page it had already released

- Fix / issue: the commit that adds this file; no issue. Requirement
  [FMT-272, rule 8](../../spec/FMT-disk-format.md#fmt-272--row-pages-are-read-in-place). In no release: it needs row pages in a store, and those exist only since
  the writer of the row form.
- Symptom: links of the document are wrong. The best case is an error, `Cannot retrieve record from cache`, for a node
  that never existed. The worst case is a commit without any error whose chain of siblings is a circle or skips nodes.
- Trigger: a transaction that writes pages before its commit, as a large one does by itself. A page of the last commit
  has rows; the transaction changes some of its records, and the changed ones are written as a fragment in the slotted form; then
  it removes one of them whose parent is on another page. DIFFERENTIAL, INCREMENTAL and SLIDING_SNAPSHOT; FULL has no
  fragments. Found by a sweep of the histories of FMT-273 with spilled pages, seed 53 of `DIFFERENTIAL` with 8 revisions, one of
  1,920 histories.
- Root cause: the writer reads a page that it has written out into memory of its own, takes the record and releases the
  page. So the record must not refer to it. For a slotted page `readDetachedRecord` makes a copy. For a page of rows it
  returned early, because a row gives a record of its own. But a merged page has slots beside its rows, for the records of slotted fragments, and
  a record from there is a view of the memory. The frame went to the next page that was read, and the view then had the
  links of a record of that page. `lookupSlotOrCached` had the same defect; no code of the product calls it.
- Fix: both go through `withoutPage`, which copies a record that is bound to a page.
- Why tests missed it: the tests of rule 8 asked rows only, not the slots beside them. The comparison of whole stores saw it only if
  the frame was used again between the read and the use, and the content of a released frame stays right until then.
- Regression test: `RowPageDetachedRecordConformanceTest`. Before the fix its three tests failed for the versioning types with
  fragments: two find the bound record itself, whatever happens to the frame; the third compares every link after removals.
- Lesson: see [LESSONS](../LESSONS.md); its text is in `docs/lessons.d/row-page-record-bound-to-released-page.md`.
