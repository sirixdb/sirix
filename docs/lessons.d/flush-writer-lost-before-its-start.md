---
kind: row
---
| A bounded wait was taken for a repaired one: a flush whose thread was lost failed after two minutes, though the waiting thread could have written it ([write-up](postmortems/flush-writer-lost-before-its-start.md)). | A limit is for work that somebody has begun. Before a thread waits, it asks whether the work has begun, and does it itself if nobody is going to. Work that waits its turn is not lost work. If the task object is used again, a late thread can claim the next work with it, so the work is complete before the claim opens. What lost work holds of a shared limit is lost to others too, so they need a way without it. | Lose the thread before its start and require success in much less than the limit, not only an end. |
