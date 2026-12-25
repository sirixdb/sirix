---
kind: row
---
| Column kernels took the widest vectors of the processor and were only measured with 256 and 512 bits. With 128 bits they were slower than their own loop, and on x86 they allocated up to 6.8 MB per call, while every result was right. | Run a kernel that follows the processor at each width it can meet, with `-XX:MaxVectorSize`, and hold allocation there as well as results. Compare with the engine's own loop: a loop written for the benchmark can have constants folded into it that the engine reads at run time, and then wins comparisons the engine would lose. | [Narrow vectors](postmortems/narrow-vector-column-kernels.md), `NarrowVectorColumnAllocationTest`, `NarrowVectorMatchWordAllocationTest` |
