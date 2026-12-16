---
kind: row
---
| Independent JSON diff requests shared a computation lock and abandoned comparisons retained readers. | Keep immutable revision comparisons request-owned; prove simultaneous progress by holding one comparison, and bound cancellation work through comparison and serialization with reader cleanup on every exit. | [Diff request concurrency](postmortems/2026-12-diff-request-concurrency.md), `DiffReadConcurrencyTest` |
