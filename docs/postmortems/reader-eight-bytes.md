# Bug: a reader of a resource with a row form takes eight bytes more than its budget

- Fix / issue: this commit
- Symptom: `ReaderStateAllocationBudgetTest` fails: opening and closing a reader allocates 2,736 bytes, the budget is
  2,728. No wrong result and no stored byte.
- Trigger: a resource with a row form. On the JSON branch that is the JSON reader alone. Here it is the XML reader too,
  which took 2,552 bytes there.
- Root cause: the budget came from a line without the row form. The fields of the row form made
  `NodeStorageEngineReader` 212 bytes long, and the JVM rounds that up to 216; 208 are enough for the budget. The join of
  the two lines added no conflict, so nobody measured the sum.
- Repair: what the reader remembers about dictionary ids in document pages has three states and was a reference to a
  `Boolean`. It is a byte now, which lies in the gap behind the booleans. The bound stays as it was.
- Why tests missed it: the test found it. It runs in a task of its own (`zeroAllocationBudgetTest`), which was not run after
  the join.
- Regression test: `ReaderStateAllocationBudgetTest`, both tests; they fail before and pass after.
- Lesson: [LESSONS](../LESSONS.md): run the budget tasks after each join of branches.
