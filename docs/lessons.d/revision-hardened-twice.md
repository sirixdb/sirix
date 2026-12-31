---
kind: row
---
| A pool stored a task and then threw, because it could not start a thread. The caller took the error for a refusal and did the work itself; later another thread of the pool ran the stored task, too, and published an old revision over a newer one. | An error of `execute` or `runAsync` does not say that the task will not run. Work that a fallback repeats is claimed with a compare-and-set before its first effect, by the task and by the fallback. Test the fallback with a pool that throws after it has stored the task. | [A revision hardened twice](postmortems/2026-12-revision-hardened-twice.md), TXN-707, `CommitThreadLossTest` |
