---
kind: row
---
| A method deferred its caller's interrupt by polling `Thread.interrupted()` in its cleanup, but the wait it called had already consumed the status and reported it as a wrapped `InterruptedException`. | Where an interrupt is deferred, take it from both places: the thread status and the cause of a failed wait. Test every blocking wait of the operation, not one of them. | [Lost interrupt of a waiting backup](postmortems/backup-interrupt-writer-wait.md), `BackupStartSnapshotConformanceTest.interruptionWhileWaitingForAWriterIsPreserved` |
