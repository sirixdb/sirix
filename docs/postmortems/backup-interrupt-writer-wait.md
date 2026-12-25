# Bug: a backup waiting for a writer lock loses its caller's interrupt

- Fix / issue: found while implementing
  [TXN-614](../../spec/TXN-transactions-durability.md#txn-614--backup-start-snapshot-and-fail-fast-resource-drop)
  (issue 1621).
- Symptom: a thread interrupted while `BackupManager.backupDatabase` waited for a busy resource got the
  expected failure, but its interrupt status was clear afterwards. A caller that checks the status to
  stop, such as an executor's worker loop, went on. `docs/BACKUP.md` promises that the status is
  restored.
- Trigger: hold a write transaction on one resource, start a backup of the database on another thread
  and interrupt that thread while it waits.
- Root cause: the backup defers the status by recording `Thread.interrupted()` before it closes its
  sessions. `beginNodeTrx` waits with `Semaphore.tryAcquire`, which clears the status when it throws
  `InterruptedException`, and wraps that exception in a `SirixThreadedException`. The later poll then
  found nothing to record. The wait for a derived resource recorded its `InterruptedException` itself
  and was not affected.
- Why tests missed it: TXN-613's interruption tests cover the derived wait and the copy. No test
  interrupted the first wait of a backup.
- Regression test: `BackupStartSnapshotConformanceTest.interruptionWhileWaitingForAWriterIsPreserved`
  (`./gradlew :sirix-core:test --tests '*BackupStartSnapshotConformanceTest'`). It fails on the previous
  backup code and passes now.
- Siblings: `AbstractResourceSession.beginNodeTrx` and `beginStorageEngineWriter` clear the status for
  every caller. They are unchanged here: setting it again at that point would leave callers to close
  file channels on an interrupted thread, which closes channels other readers share. The backup reads
  the cause instead.
- Lesson: take a deferred interrupt from the thread status and from the cause of a failed wait; see
  [LESSONS.md](../LESSONS.md).
