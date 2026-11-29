---
kind: row
---
| A spill benchmark's small allocator prevented the baseline's final repair from completing. | Fix the same epoch bound on both arms independently of memory headroom, preserve the full workload, and execute the baseline before recording comparisons. | [TXN-908 baseline memory](postmortems/2026-11-txn908-baseline-memory.md), `DescendantCountWriteBenchmark.bulkImport` |
