---
kind: row
---
| A paused worker could have completed different amounts of startup work before reference collection and fault replay, changing the numbered write sequence. | Drain paused startup work before arming both counters; pause prevents future background work but does not specify the current frontier. | [Fault-sweep write-up](postmortems/failed-write-derived-frontier.md), `FailedWriteConformanceTest.everyFailingWriteOfACommitKeepsTheCommittedRevisions` (TXN-706) |
