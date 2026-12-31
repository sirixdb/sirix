---
kind: row
---
| `rollback` and `revertTo` both close the page writer and create a new one. Only `rollback` said what holds when the second step fails. | When a method gives up the old object before it has the new one, write down the state after each step that can fail, and let every method that does so share one failure path. Test it by failing each read in turn. | [A revert that fails halfway](postmortems/2026-12-revert-failing-halfway.md), `FailedRevertConformanceTest` |
