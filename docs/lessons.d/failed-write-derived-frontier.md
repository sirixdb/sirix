---
kind: row
---
| A test paused a background worker after opening the resource that wakes it, and then numbered the writes. Which writes had happened by then was up to the scheduler, and usually the sweep no longer covered the worker's first commit. | Put a background worker on hold before the step that wakes it, and assert that the work under test is in the trace. | [Fault-sweep write-up](postmortems/failed-write-derived-frontier.md), `FailedWriteConformanceTest.everyFailingWriteOfACommitKeepsTheCommittedRevisions` (TXN-706) |
