# Bug: A commit waited forever for a thread that sorted a bulk-built index

- Fix / issue: TXN-707 clause 6.
- Symptom: a commit that builds a projection in bulk, or the creation of an index over existing records, never ended after a thread of the common pool had died.
- Trigger: more than 8,192 entries, and a pool thread that dies in its first allocation with a part of the sort it has taken.
- Root cause: `HOTBulkSlotLoader` and `AbstractHOTBulkIndexLoader` sorted their entries with `IntArrays.parallelQuickSort`. It
  forks a part to the common pool and joins it, and a join waits without a limit for a task whose thread is gone.
- Why tests missed it: the repair of the [background commit](background-commit-without-a-thread.md) replaced the parallel stream it had found. The
  other fork/join work of a commit was left as a note in the specification. A call graph from the commit now shows that these
  two sorts were all of it.
- Regression test: `BulkIndexThreadLossTest`; on the old code the projection and the value indexes wait until the limit of the test.
- Siblings: `SegmentGroupCanonicaliser` sorts in parallel for a query. No commit waits for it, and it is unchanged.
- Lesson: see [the lessons](../LESSONS.md), "A library call hid a fork and a join".
