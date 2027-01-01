# Bug: a function answered for the item that was read last

- Fix / issue: the commit that adds this file.
- Symptom: `let $x := $d[0] let $y := $d[1] return sdb:child-count($x)` counted the children of `$d[1]`. `sdb:path`,
  `sdb:select-parent`, `sdb:descendant-count`, `sdb:hash` and `sdb:level-order` had the same fault. `sdb:path` was
  empty for every array element, `/[0]` for the root array and `/t/[]/[4]` for the array at `t[4]`. The second pass
  over `sdb:level-order(...)` or over an index scan found nothing.
- Trigger: two objects or arrays of one document in a query; any array element; a sequence bound to a variable and
  used twice.
- Root cause: all items of a transaction share its cursor. `getTrx()` of XML nodes and of JSON atomic values puts the
  cursor back on the item, `getTrx()` of JSON objects and arrays did not. `sdb:path` took the steps from the path
  summary, which knows no elements, and then assigned the counted positions to the steps from the wrong end. The two
  kinds of sequence held one iterator for all passes.
- Why tests missed it: each test asked one item. The expected output of `testCreateAndScanNameIndex` even held the
  fault: three arrays were listed with the path of the last item of the sequence.
- Regression test: `StoredItemPositionTest`, `StoredItemPathPropertyTest`, `JsonItemPathsTest` and
  `XmlSequencePassesTest`; before, 24 of the 36 cases of the first two failed.
- Lesson: a function over items is tested with two items at the same time
  ([lesson](../lessons.d/shared-cursor-of-items.md)).

## Follow-up: the repair moved the cursor once per row of an index scan

- Symptom: `IndexRoutedGroupWorkBudgetTest.timestampSourceKeepsHistoricalProjectionServingWithoutBootstrapPins` failed.
  A valid-time index scan of 2,600 rows moved the cursor to its document 2,600 times more than before, and a group
  served from the projection moved it although it reads no record.
- Root cause: `getTrx()` now places the cursor, and about eighty callers use it only to reach the revision, the reader
  or the session. The valid-time scan does so for every row.
- Fix: `getTrxUnpositioned()` gives the transaction without moving it, and those callers use it. `getTrx()` keeps
  placing the cursor, so that a caller that does not choose gets the right answer.
- The budgets of the valid-time slice and of the temporal aggregate watch the reader through a mocked item. They
  hand the watched reader out by both methods now; otherwise their upper bounds hold because nothing is seen. Their
  lower bounds showed it.
- Why it was missed: the repair was checked with the tests of the functions it changed, not with the budget package.
- Lesson: a getter that begins to do work is a change to all of its callers; run the budget tests of the module.
