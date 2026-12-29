---
kind: row
---
| Closing a database failed by chance after milliseconds: the close waited with `Thread.join(Duration)`, ignored its answer and asked `isAlive()`. The JVM marks a thread as terminated a moment before it clears what `isAlive()` reads (6 of 307,794 joined threads, 19 of 218,314 in a second program). | Use the answer of the wait: `if (!thread.join(limit))`. Never decide by a second question whose answer may lag behind the first. | [Ended worker looks alive](postmortems/2026-12-29-ended-worker-looks-alive.md), `DerivedMaintainerCloseTest` |
