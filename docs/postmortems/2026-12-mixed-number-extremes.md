# Bug: `min` and `max` over mixed numbers changed the value they returned

- Fix / issue: no issue; found while reviewing the filtered aggregates of
  [QRY-903](../../spec/QRY-query-execution.md#qry-903--both-routes-give-the-same-answer), fixed by the
  pull request that adds this file. The fault is older than that pull request.
- Symptom: `max` over `9007199254740993` and `1.5e0` returned the double `9.007199254740992E15`, which
  is another number. Where the value survived, its type did not: the smallest of `1` and `2.5` was the
  decimal `1`, the interpreter returns the integer `1`.
- Trigger: `min` or `max`, filtered or not, answered by the vectorized executor over a field that holds
  numbers of more than one type.
- Root cause: the executor keeps one extreme per number type and joined them by converting each to the
  widest type present. The language compares after such a conversion, but returns the item itself.
- Fix: `MixedAgg.extreme` compares the extremes per type and returns the one that wins, unconverted.
  Where two of them share one double and differ in value, the order of the items decides; the executor
  does not know it and leaves the query to the generic pipeline. Where they are equal in value, the
  type of the result is left open by QRY-903.
- Why tests missed it: no differential test of `min` or `max` had a field in which an integer above
  2^53 stood beside a double, or compared the type of the result.
- Regression test: `MixedNumberExtremesTest`. 12 of its 18 cases fail without the fix, none with it.

  ```sh
  ./gradlew :sirix-query:test --tests '*MixedNumberExtremesTest'
  ```

- Siblings checked: `sum` and `avg` over the same fields; both convert by definition.
- Lesson: an aggregate that selects a value returns the selected value. The permanent destination is
  [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/mixed-number-extremes.md).
