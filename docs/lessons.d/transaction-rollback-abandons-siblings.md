---
kind: row
---
| Commit gained failure isolation and terminal deregistration, but explicit rollback did not: one failing participant stranded its siblings and left the aborted facade for shutdown to commit. | When one exit path of a coordinator gets terminal cleanup, specify and fault-inject every exit path. Include the checks before the work, with participants that are already closed or terminal. | [Abandoned siblings](postmortems/2026-12-transaction-rollback-abandons-siblings.md), `TransactionFailureConformanceTest`, `TransactionCompensationPropertyTest` |
