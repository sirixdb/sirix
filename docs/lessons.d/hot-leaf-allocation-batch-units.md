---
kind: row
---
| Single-shot JMH GC samples were compared as bytes per logical operation although they describe an entire batch, falsely reporting profiler residuals as allocation regressions. | Normalize the producer's batch unit before applying an operation-level limit; drive the real consumer with equal and different batch sizes and a genuine per-operation loss. | [Allocation batch units](postmortems/2026-11-29-hot-leaf-allocation-batch-units.md), `bundles/sirix-benchmarks/scripts/test_check_hot_leaf_allocation.py` |
