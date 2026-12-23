---
kind: row
---
| A deleted snapshot target returned 410 through collection lookup but 500 through resource context binding. | Enumerate every route that opens the same target, including context binding, and put the absence check before each open at a shared boundary. | [Snapshot boundaries](postmortems/2026-12-query-snapshot-boundaries.md), `QueryRevisionPagingTest` |
