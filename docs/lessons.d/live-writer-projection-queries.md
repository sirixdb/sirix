---
kind: row
---
| A live writer's executor reported a miss as `null` and accepted comparisons it could prove nothing about, so queries failed that the document answers; its root check moved the shared cursor without the lock that a timed commit holds. | Compare queries over uncommitted state with the interpreter through the compiler, not through the executor's methods. Decline what is unproven. Move a writer's cursor only inside `runLocked`, and test it with the commit held between its engines. | [Live writer projection queries](postmortems/2026-12-live-writer-projection-queries.md), `LiveWriterArrayFieldPropertyTest`, `TimedCommitRootCheckTest` |
