# Bug: a backup that was killed halfway restores without its missing resources

- Fix / issue: found while reviewing
  [TXN-614](../../spec/TXN-transactions-durability.md#txn-614--backup-start-snapshot-and-fail-fast-resource-drop)
  (issue 1621). Every earlier version of `BackupManager` has it.
- Symptom: the process of a backup is killed, or the machine stops, while the second of three resources
  is copied. The directory it leaves is accepted by `BackupManager.restoreDatabase`, which reports
  success and restores one resource. Nothing says that two are missing.
- Trigger: end the process at any moment after the first resource was copied, then restore the target.
- Root cause: `dbsetting.obj` makes a directory a database, and the backup copied it first. From then on
  the target passed for a database whatever it still lacked. Only the exit of the killed process told
  the difference. A restore had the same order, and its target could also be opened before the
  resources had their fresh incarnation ids (FMT-209).
- Why tests missed it: the failure tests let the backup fail inside a living process, where the cleanup
  removes the target. No test looked at the target as it is on disk before the backup returns.
- Regression test: `BackupStartSnapshotConformanceTest.anUnfinishedTargetIsNotADatabase`
  (`./gradlew :sirix-core:test --tests '*BackupStartSnapshotConformanceTest'`), JSON and XML. It copies
  the target at every step of a backup and a restore and requires that a restore refuses the copy.
- Siblings: `BackupManager.restoreDatabase`, repaired with it. The creation of a database and of a
  resource is not affected: it has its own order and recovery (TXN-101, TXN-615, FMT-209).
- Lesson: write the file that makes a directory valid last; see [LESSONS.md](../LESSONS.md).
