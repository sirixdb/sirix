# Bug: `ne` failed over whole numbers and decimals, and was false for whole numbers and a fraction

- Fix / issue: the commit that adds this file.
- Symptom: `count(for $u in jn:doc('db','r')[] where $u.v ne 2 return $u)` ended with `BIDY0300: Sirix vectorized
  predicate-count failed: bad cmpOp 6` instead of a count.
  `where $u.v ne 2.5` was worse: over whole numbers it gave no record at all, where every one of them differs from 2.5,
  and `not($u.v ne 2.5)` gave all of them. No error said so.
- Trigger: a comparison `ne` with a whole number, on a page where the field has at least one decimal beside whole
  numbers: `[{"v":1},{"v":2.5}]`. With whole numbers only, texts or doubles in between, the same query was answered.
- Root cause: `ne` got an operator code of its own (`OP_NE`), because it is not the negation of `eq` for a record without
  the field. The places that ask for the operator were not all changed with it. For a decimal literal
  `precomputeDecLongArm` brings the comparison to whole numbers once for the query; it had no case for the new code either,
  and its default says *false for every whole number*. Every evaluator, a projection too, then used that. A page that its columns cannot decide is evaluated by `evalCompiledBatchRec`, 256 records at a time. This
  evaluator replaces what is not a whole number by a sentinel that the comparison rejects, and chooses the sentinel by
  the operator. Its switch had no case for the new code, and the default throws. The switches of the columns, of single
  records and of the generated code had got theirs.
- Why tests missed it: the tests of `ne` have fields of one type, whose pages are decided from columns, and the tests of
  mixed types compare with `gt` and `lt`. No test crossed the operators with the routes.
  The differential test of two forms of page crosses them, and found the error, but not the wrong answer: both forms asked
  the same precomputed comparison and agreed.
- Regression test: `NotEqualOverMixedNumbersTest`; its cases with decimals ended with the error above, and those with a
  fraction as the literal gave 0, before the fix. `RowPredicateConformanceTest`, which found the second fault, asks a
  model of plain values.
  `RowScanValuesConformanceTest`, which found it, crosses ten kinds of fields with seventeen literals and all
  operators, on stores of both page forms.
- Lesson: a new operator code needs a test in each evaluator of the predicate, and a model that shares no code with
  them, see
  [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
