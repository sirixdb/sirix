---
kind: row
---
| A cached revision fragment kept a separate heap copy of an overflow value each time FSST sampled it; the frame budget saw only its native slot. | Charge stored overflow payloads to a shared heap budget with deterministic eviction. Test live retained heap during a long history, and test that uncommitted carriers survive the persistence boundaries. | [Cached fragments retain written overflow values](postmortems/2026-12-30-overflow-fragment-heap-retention.md), `OverflowHistoryHeapTest`, `OverflowPageSwizzleTest`, `OverflowRecordOwnershipTest` (MEM-204) |
