---
kind: row
---
| A cache bounded by its number of entries ran the heap out while it was almost empty: one entry kept up to 1.5 MB alive, and pointers in cached pages kept evicted pages alive. | Bound a heap cache by the bytes its entries keep alive, everything they point at included, and test the bound by counting the objects reachable from the cache at the largest configuration, in a small heap. | [Parent page heap](postmortems/parent-page-heap-unbounded.md), `ParentPageHeapBoundTest`, `HOTIndirectPageCacheTest` |
