# Bug: a scan of rows took a value of another type for "no match"

- Fix / issue: merge `518fe3314`. The fault came with the join of two branches and was never on main.
- Symptom: `where $r.a lt 5` over a store of row pages left out a record whose `a` is a text. Over slotted pages, and by
  QRY-208, the query fails with a type error.
- Trigger: a comparison of a field that has values of two types, on a page of rows.
- Root cause: both branches answer conditions without the evaluator. The repairs made the rule for null and for values of
  other types one rule for every route (QRY-208). The row form brought a route of its own, `RowPredicate`, that had been
  written to the old rule. The files differ, so git merged them without a conflict.
- Why tests missed it: the table test of the rule ran over slotted pages only.
- Regression test: `WhereConditionPropertyTest` runs over slotted pages, pages of rows and both; `RowPredicateConformanceTest`.
  The old `RowPredicate` fails the first.
- Lesson: see [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
