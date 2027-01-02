# Bug: a record path was treated as a list of names

- Fix: TXN-914, JSON array projection membership and maintenance. Found while the rule that the
  record path of a JSON projection ends in an array was written.
- Symptom:
  - In `{"a":{"v":7}}`, `sum(for $r in $d.a[] return $r.v)` answered 7 and
    `count(for $r in $d.a[] where $r.v > 1 return $r)` answered 1, with and without an index. An
    object has no elements, so both answers are 0.
  - A projection over `/[]//[]` was built without the rows of an array that lay in an object, if
    another matching array did not. No error was raised.
  - A projection over `/records/[]` read every node of the document while it was built.
  - A projection over `/a/[]` that was defined before the load missed a nested array that was the
    first element of `a`. For `{"a":[[],1]}` the count of rows at the end of the load did not add up,
    and the load was refused. For `{"a":[[]]}` no array of the record path was known at all, so there
    was nothing to count: the load succeeded without the row, and the next change of the document
    could not be committed.
- Trigger: an object where the query expects an array; an object without a name on the way from the
  root to a record array; a named array whose first element is an array, in a load.
- Root cause: three places left out the steps that have no name.
  - The vectorized executor compared only the named steps of the source path with the path summary,
    because a comment said that the summary has no array steps. It has them. `/a/v`, a field of an
    object, was therefore taken for `/a/[]/v`, a field of an array's elements.
    [TXN-914](../../spec/TXN-transactions-durability.md#txn-914--json-array-projection-membership-and-maintenance)
    had already closed this for the document root, but not for a named place.
  - The builder descended only into nodes whose path class lies above a record array. An object
    without a name has no path class, so the walk stopped there. If it had found nothing at all, a
    second walk over every node gave the right rows, which hid the fault and its cost.
  - The load learns the path class of a record array from the message about its first element, which
    carries the class of the array around it. The message about a named array itself is skipped, since
    it is a field. An element that is an array carries a class of its own, so nothing had told the load
    about the array around it.
- Why tests missed it: the two walks were compared on `/[]` and on paths below one array, where the
  second walk always ran. The answers of the executor were compared on sources that were arrays, and
  the one test with an object had it at the root. Loads with nested arrays began with an object or
  a scalar, or had their array at the root, whose class is known from its own message.
- Regression tests: `JsonProjectionRecordPathTest` compares the rows of each way to build an index, and
  of its maintenance, with a walk that writes down the paths itself.
  `JsonProjectionRecordPathQueryTest.everyAnswerIsThatOfTheDocument` compares the executor with the
  interpreter over arrays, objects and other values at the same place.
  `ProjectionBuildWalkWorkBudgetTest` counts the cursor moves of a build. They fail before the repair.
  `JsonProjectionRecordPathTest.aNamedArrayThatStartsWithANestedArrayHasItsRows` is the history that
  the random test `randomHistoriesHaveTheRowsOfTheDocument` found.
- Lesson: compare paths step by step, also the steps without a name, and do not let a fallback
  answer for a walk that found nothing. See [Lessons](../LESSONS.md).
