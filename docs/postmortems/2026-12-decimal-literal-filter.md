# Bug: filters with a decimal literal selected the wrong numbers

- Fix / issue: no issue; found while reviewing the filtered aggregates of
  [QRY-906](../../spec/QRY-query-execution.md#qry-906--aggregates-the-number-column-answers), fixed by
  the pull request that adds this file. All four faults are older than that pull request.
- Symptom, each compared with the interpreter:
  1. `$r.x ne 2.5` over integers selected nothing instead of every record, in counts and in
     aggregates, with and without a projection index.
  2. `count(… where $r.x ne 3 …)` failed with `bit:BIDY0300: … bad cmpOp 6` as soon as `x` also held a
     decimal or a double.
  3. `$r.x eq 999.99999999999999999999 or $r.x eq 2` also counted the integer 1000.
  4. `($r.x gt 9007199254740992.1 and $r.x lt 9007199254740992.3) or ($r.x gt 5 and $r.x lt 4)`
     counted 0 although 9007199254740992.2 was stored.
- Trigger: a filter on a number field that the vectorized executor answers, and
  1. `ne` or `!=` with a literal that has a fraction or lies outside the range of a long;
  2. a count with `ne` and an integer literal over a field of mixed number types;
  3. a disjunction with `eq` and a literal so close to an integer that its double is that integer;
  4. bounds with no integer and no double between them, but with decimals between them.
- Root cause: one comparison has several implementations, one per number type and route, and each of
  them translates the operator and the literal once more. (1) The translation for integers had no case
  for `ne` and fell into its default, "never true". (2) The batch evaluator chose the marker for a
  value that is no long per operator and had no case for `ne`. (3) The fold of a disjunction asked the
  literal's double, not the literal, whether it is an integer. (4) A filter counted as unsatisfiable
  when no long and no double satisfied it; the decimals between two doubles were forgotten.
- Fix: (1) and (2) have a case for `ne`, and an operator without a case now throws. (3) uses the exact
  floor and ceiling. (4) `noNumberSatisfies` asks for bounds that stay apart after one step towards
  each other. The bounds for decimal columns moved to `DecimalBounds`, which takes them from the
  comparison at each scale of a column.
- Why tests missed it: no differential corpus of the column routes combined `ne` with a decimal
  literal, or with a field of mixed number types, or had a literal whose double is another number.
- Regression test: `DecimalLiteralFilterTest` compares each shape with the interpreter through a fixed
  and an automatically installed executor. `DecimalBoundsProperty` compares the bounds with the
  comparison they replace. With only the tests and their fixture taken from the fix, 24 of the 32 cases
  of the first fail on the base; the second tests a class that does not exist there.

  ```sh
  ./gradlew :sirix-query:test --tests '*DecimalLiteralFilterTest' --tests '*DecimalBoundsProperty'
  ```

- Siblings checked: every switch over the operator codes in `SirixVectorizedExecutor`, and random
  trees of `and`, `or` and `not` with literals at the edges of exactness over fields of every mixture
  of integers, decimals and doubles: 17,200 queries, no other value than the interpreter's.
- Lesson: a switch over operators has no default that answers. The permanent destination is
  [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/decimal-literal-filter.md).
