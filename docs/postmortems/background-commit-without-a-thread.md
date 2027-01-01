# Bug: A pipelined commit waited forever for a thread that had died

- Fix / issue: TXN-707.
- Symptom: with `KEEP_OPEN_ASYNC_COMMIT` and little heap, threads of the common pool ended with `OutOfMemoryError`
  in the uncaught handler, and the commit then stood for more than nine minutes. Nothing ended the wait: no
  exception, no interrupt, no time limit. The writer could be neither rolled back nor closed.
- Trigger: XML, INCREMENTAL, automatic commits, 1,100 records with long values, a heap that is too small. Without
  memory pressure: keep every thread of the common pool busy, or drop the submitted task, and wait for the commit.
- Root cause: two waits assumed that a task given to the common pool ends.
  1. The hardening gives the async slot back in a `finally`. A task that no thread ever runs does not reach it, and
     `Semaphore.acquireUninterruptibly` has no other end.
  2. The page serialization was a parallel stream. `ForkJoinTask` catches what a task throws and allocates a record
     for it. Without memory that allocation throws as well, the thread dies, the task never completes, and the terminal
     operation joins it forever.

  Three more faults were behind them. A failure between the write of the beacons and the publication closed the
  storage writer before the resource was fenced; that close reads the beacons and publishes the uncertain revision.
  A writer whose pipelined commit had failed for a known reason, and that had begun the next revision, could never
  be closed: the close asked for a rollback, and the rollback reported the failed commit. And the next automatic
  commit set the state of such a writer back to running.
- Why tests missed it: the failure tests threw from inside the task, so the `finally` always ran. No test lost the
  task or the thread, none stopped it, and none failed a step behind the hardening but in front of the publication.
- Regression test: `BackgroundCommitFailureConformanceTest`, `BackgroundCommitTest`, `BoundedParallelPassTest`. On the
  old code `aCommitDoesNotNeedAThreadOfTheCommonPool` waits until its time limit.
- Two faults of the repair itself, found by its later tests:
  - A part that failed with an unknown outcome was fenced behind the attempt to close its storage writer. That attempt
    leaves an unfenced writer open, and nobody closed it afterwards, so one buffer outside the heap was lost each
    time. The part closes it behind the fence now, and the fixture of the tests compares the lent buffers before and
    after every case. Until then the tests looked only at the open files.
  - A refused task that the calling thread then could not finish was reported with that failure itself unless a
    durability barrier had failed. TXN-705 clause 2 asks for the unknown outcome in both cases.
- A third fault of the repair, found by a test that failed once in some hundred runs under load: the waiting call asked first
  whether the part had finished and then whether it was running. A part that finished in between, with its slot still
  taken, answered no to both, and a commit that was durable and published ended its writer with "its thread has ended".
  It is one question now, `BackgroundCommit.isAbandoned`, and `aPartThatEndsWhileACallLooksAtItIsWaitedFor` lets the part end
  between two looks.
- Lesson: see [the lessons](../LESSONS.md), "A wait for another thread".
