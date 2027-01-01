# Bug: the fault sweep raced with the maintenance of the derived resource

- Fix / issue: https://github.com/sirixdb/sirix/pull/1747, a failure of the macOS core-non-index job in run 52889822207. The product is
  not affected.
- Symptom: `FailedWriteConformanceTest` reported once each that operations 59 and 60 were not reached
  in the FILE_CHANNEL JSON_DERIVED commit sweep. Each operation runs with at least two faults, so the
  same code reached the operation in one run and not in the next.
- Trigger: the first session of a resource with a derived sibling registers it and wakes the
  background worker. The test paused the maintenance only after that.
- Root cause: `pause()` waits for a batch in progress and stops later ones, but says nothing of the
  batches before it. With the same store and program, 56 of 60 runs counted 60 operations and 4
  counted 46, because the worker had published its first batch before the count began. With the pause
  delayed by 300 ms, 10 of 10 counted 46.
- Why tests missed it: both the reference and the replay usually won the race. The template store was
  made with the worker running, too, so it usually held the first derived commit already. The sweep
  then passed without ever failing a write of that commit, its index catalogue among them.
- Regression test: `FaultedShape.open` pauses the maintenance before any session wakes the worker,
  for the template and for every case; 70 of 70 runs then count 60 operations, with and without the
  delay. `everyFailingWriteOfACommitKeepsTheCommittedRevisions` (TXN-706) asserts that the first
  catalogue of the derived resource is among the numbered writes. That assertion fails with the old
  order for both storage backends.
- Lesson: put a background worker on hold before the step that wakes it, and assert that the work
  under test is in the trace. See [lessons](../LESSONS.md).
