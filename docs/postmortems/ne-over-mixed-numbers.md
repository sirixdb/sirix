# Bug: `ne` over a field with whole numbers and decimals failed the query

- Fix / issue: the commit that adds this file.
- Symptom: `count(for $u in jn:doc('db','r')[] where $u.v ne 2 return $u)` ended with `BIDY0300: Sirix vectorized
  predicate-count failed: bad cmpOp 6` instead of a count.
- Trigger: a comparison `ne` with a whole number, on a page where the field has at least one decimal beside whole
  numbers: `[{"v":1},{"v":2.5}]`. With whole numbers only, texts or doubles in between, the same query was answered.
- Root cause: `ne` got an operator code of its own (`OP_NE`), because it is not the negation of `eq` for a record without
  the field. A page that its columns cannot decide is evaluated by `evalCompiledBatchRec`, 256 records at a time. This
  evaluator replaces what is not a whole number by a sentinel that the comparison rejects, and chooses the sentinel by
  the operator. Its switch had no case for the new code, and the default throws. The switches of the columns, of single
  records and of the generated code had got theirs.
- Why tests missed it: the tests of `ne` have fields of one type, whose pages are decided from columns, and the tests of
  mixed types compare with `gt` and `lt`. No test crossed the operators with the routes.
- Regression test: `NotEqualOverMixedNumbersTest`; its four cases with decimals ended with the error above before the fix.
  `RowScanValuesConformanceTest`, which found it, crosses ten kinds of fields with seventeen literals and all
  operators, on stores of both page forms.
- Lesson: a new operator code needs a test in each evaluator of the predicate, see
  [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
