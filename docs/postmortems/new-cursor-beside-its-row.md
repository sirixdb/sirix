# Bug: A new cursor did not take over the page of rows it stands on

- Fix / issue: the commit that adds this file. The fault came with the late copies of rows and was never outside this branch.
- Symptom: every answer was right. The first move of a new read cursor looked up the page of the document root once more, although the reader had
  just read it. On `main` and on a slotted page the cursor holds that page from the start.
- Trigger: a new read cursor on a store whose first page is one of rows, and a move on that page.
- Root cause: `AbstractNodeReadOnlyTrx.holdPageOfFirstRecord` left when the record of the document root was not bound to a page. That was right while a
  record of a row was written out into a page. A late copy reads its row and is bound to no page, so the branch for rows behind that question was
  reached only when the root had no row.
- Why tests missed it: the tests of the guard of a new cursor ask for the page of a store with slots, the comparison of both forms compares answers, and
  the budget of moves counts from the first move to another page on. The mutation run showed two conditions of the branch that no test decided.
- Regression test: `RowReadWorkBudgetTest.aNewCursorHoldsThePageItStandsOn`, for the four versioning types. It counted one lookup before the repair and none after it.
- Lesson: [new-cursor-beside-its-row](../LESSONS.md) (fragment `docs/lessons.d/new-cursor-beside-its-row.md`).
