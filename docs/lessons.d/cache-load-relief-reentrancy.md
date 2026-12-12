---
kind: row
---
| A page loader ran inside the cache map's `compute`. When the allocator refused the load's frame, relief evicted from the same map on the same thread: the loaded mapping was lost while its weight stayed charged, and the loading thread and an evictor took the bin lock and the eviction lock in opposite orders. | Run nothing that can allocate inside a concurrent map's compute function: load under a per-key lock and let the map see only the finished page. For a callback that any allocation can trigger, list the locks every allocating caller holds and test the callback from inside the deepest one, with keys that share a hash code. | [Load relief write-up](postmortems/cache-load-relief-reentrancy.md), `ShardedPageCacheLoadReliefTest` |
