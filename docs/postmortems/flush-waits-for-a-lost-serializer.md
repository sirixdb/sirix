# Bug: A lost serializer thread kept the writer until the process ended

- Fix / issue: TXN-708. Found by a model of the flush, [finding 6](../model-checking/bug-report.md).
- Symptom: with `KEEP_OPEN_ASYNC_FLUSH`, a thread of the serializer pool ended before it took its work. After the
  stall time the insert failed. Rollback and close then refused each time, and no other writer of the resource was
  admitted until the process ended.
- Trigger: a pool thread that dies in its first allocation, or that the pool cannot start.
- Root cause: two threads wait for each other's result, and only one of the waits had a limit. The writer waits for the
  thread that writes the flush, for at most the stall time. That thread waited for the serializers with
  `CompletableFuture.join`, without one, and inside the task a parallel stream waited for the tasks it had split off. The
  writer may not free pages while the writing thread runs (TXN-504), so the bounded wait only moved the hang to the close.
- Why tests missed it: the failure tests threw inside the task or stopped the writing thread. None lost a serializer.
  The repair of the [background commit](background-commit-without-a-thread.md) had removed the same two waits from the
  commit and left them here, as a note in the specification.
- Regression test: `CommitThreadLossTest.aDeadSerializerDoesNotKeepTheWriter`, `FlushSerializerLossTest`. On the old
  code 10 of the 11 cases fail; the one that passes is a serializer that throws.
- Lesson: see [the lessons](../LESSONS.md), "A limit on one wait".
