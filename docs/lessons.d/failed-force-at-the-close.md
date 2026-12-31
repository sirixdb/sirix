---
kind: row
---
| The force at the close of a storage failed, was logged, and left no recovery marker; the next writer trusted revision records that only the page cache held, and a power failure after 17 more commits lost one of them. | A failure that nobody is told about has to leave a durable trace for whoever comes next. Fail every barrier of a life cycle in turn, the ones of the close included, not only those of a commit. | [Records after a failed force](postmortems/2026-12-revision-records-after-failed-force.md), `RevisionRecordsAfterFailedForceTest` |
