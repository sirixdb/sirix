---
kind: row
---
| A zero-allocation budget for a vector kernel passed on an AVX-512 machine and failed on an AVX2 one: `reduceLanes(MIN)` over longs has no compiled form there and boxes its vector. Two of the budget's four widths never entered the vector loop. | Run a vector kernel's allocation budget at every vector width that ships, not only the machine's own, and choose inputs that enter the vector loop. | [Number column extremes](postmortems/2026-12-number-column-extreme-allocation.md), `NumberRegionFilteredAggregateAllocationTest`, `:sirix-core:numberColumnAvx2AllocationTest` |
