# Bug: one revision was hardened twice, and the later one took an acknowledged revision back

- Fix / issue: finding 2 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-703](../../spec/TXN-transactions-durability.md#txn-703--depth-one-async-commit-pipeline),
  [TXN-707](../../spec/TXN-transactions-durability.md#txn-707--a-commit-in-the-background-ends-in-bounded-time).
- Symptom: none at first. Readers saw the older revision again, and the next commit wrote the newer, acknowledged
  one a second time with other content.
- Trigger: `KEEP_OPEN_ASYNC_COMMIT`. The common pool stores the task that hardens revision 1 and then fails to
  start a thread for it (`OutOfMemoryError`). Other work of the program starts a thread of the pool, which finds the
  stored task. The thread is descheduled after it has hardened and before it publishes; the next writer commits revision 2.
- Root cause: the writer read the error of `CompletableFuture.runAsync` as "the task was not accepted" and
  hardened the revision itself. An executor may throw after it has stored the task, so two threads
  hardened and published one revision. The publication sets the newest revision without a look at the present one, because
  each revision had one publisher.
- Why tests missed it: the tests of a refused submission used an executor that throws and keeps nothing.
- Regression test: `CommitThreadLossTest.aLateHardeningDoesNotTakeAnAcknowledgedRevisionBack`, in a JVM of its own
  with a thread factory that fails once. It failed on the code before. `Pipeline.tla` has the same history
  (`MC_hunt_start_fails_head`) and none with the repair.
- Repair: whoever hardens a revision claims it first with a compare-and-set (`BackgroundCommit.claim`). The other thread finds
  it claimed and does nothing. The claim is one operation for each commit in the background.
- Siblings: the flush in the background claims its write in the same way and did so before. The task that stays in
  the pool also kept the commit of the next writer from getting a thread; that is
  [the commit that waited for ever](background-commit-without-a-thread.md).
- Lesson: see [LESSONS.md](../LESSONS.md): an exception of `execute` does not say that the task will not run.
