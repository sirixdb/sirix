---
section: Fixed
---
- **The compact-image pool leaves the page frames their memory, and a full block class no longer walks
  the cache.** The pool keeps at most an eighth of `sirix.allocator.maxSize`, or the hot-image share
  where that is smaller. Before, a heap larger than twice the allocator budget let its slabs, which
  stay reserved until shutdown, refuse page frames for the life of the process
  ([#1565](https://github.com/sirixdb/sirix/issues/1565)). At default settings nothing changes unless
  the heap is larger than twice that budget. A decode the pool refuses now examines at most 32 blocks
  of its size class instead of every cached compact image, and allocates nothing while it does
  ([#1564](https://github.com/sirixdb/sirix/issues/1564),
  [write-up](docs/postmortems/2026-12-compact-image-pool-ceiling-and-relief.md)).
