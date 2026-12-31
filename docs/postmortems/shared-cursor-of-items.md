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
