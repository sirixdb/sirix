# Bug: column filters compared double literals exactly

- Fix / issue: no issue; found while specifying the filtered aggregates of
  [QRY-906](../../spec/QRY-query-execution.md#qry-906--aggregates-the-number-column-answers), fixed by
  the pull request that adds this file.
- Symptom: a filtered count answered from the page columns could differ from the interpreter. For
  integers around 2^53, `$r.x gt 9007199254740992e0` counted 160 records where the interpreter counts
  120. For decimals that share one double with the literal, `$r.x gt 1990.5e0` counted 40 instead of 0.
  `$r.x ge 0` over a stored `-0.0` counted 80 instead of 77. No error was raised.
- Trigger: a filter with an `xs:double` literal over integers above 2^53 or over decimals, or a filter
  whose literal is zero over a double column that holds a negative zero. The resource has no
  projection index that answers the query. Single comparisons, conjunctions, disjunctions, negations,
  filters over two fields and filtered group counts were affected.
- Root cause: the language compares an `xs:double` with any other number as two doubles
  (`Double.compare` of the images). The planner folded the literal into bounds of the exact value
  space: a long interval from the literal's floor and ceiling, and a decimal interval from its exact
  decimal expansion. The two orders agree only where each stored value has a double of its own. The
  double kernels compared with `>=` and `<=`, for which `-0.0` equals `0.0`, while `Double.compare`
  orders it below. The record route and the projection route already used the images.
- Fix: a double literal folds to the interval of longs whose image satisfies the comparison. It
  folds to the interval of decimals whose image satisfies it in the same way, taken at the scale of the
  column (`DecimalBounds`). A
  double column no longer decides a bound that separates the two zeros (`SignedZeroBounds`), unless
  it lies on one side of zero or its encoding cannot hold a negative zero, as is the case for every
  ordinary decimal-like double column.
- Why tests missed it: the differential corpora of the column routes used years, prices and small
  random integers. All of them have exact doubles, so an exact comparison and an image comparison
  agree. No corpus held a negative zero.
- Regression test: `ColumnFilterDoubleLiteralTest` compares every operator and filter shape with the
  interpreter; 19 of its 94 cases fail without the fix. `SignedZeroBoundsTest` covers
  the rule for the zeros.

  ```sh
  ./gradlew :sirix-query:test --tests '*ColumnFilterDoubleLiteralTest' :sirix-core:test --tests '*SignedZeroBoundsTest'
  ```

- Siblings checked: every place that folds a literal into column bounds. These are the single
  interval, the union of intervals, the conjunction over several fields, the predicate tree and the
  group filter, which uses the first. All shared the cause and are fixed. The projection route
  compares images already.
- Lesson: derive an interval from the comparison it replaces, and test it where the operand types
  disagree. The permanent destination is [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/column-filter-double-literal.md).
