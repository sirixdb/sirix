---
section: Fixed
---
- **Compact HOT-leaf images live in a compact-image pool inside the allocator budget.** A compact
  fragment decode no longer creates an automatic arena: its image goes into a block of one pool
  whose slabs are reserved from the allocator budget in 256 KiB units, never above the HOT image
  share, and stay charged until the allocator shuts down. A decode costs 192 B less heap and no
  longer jitters with garbage-collection timing. When the pool's account is full, the decoder evicts
  one compact image of the same size class and otherwise decodes into scratch memory that the
  fragment cache does not retain. A hot-image share below one 256 KiB unit funds no pool
  block, so native compact images are read through scratch without being retained and startup now
  warns, naming the minimum, the requested value and the ceiling; the caches that share that ceiling
  and own no pool block keep their budgets
  ([write-up](docs/postmortems/2026-11-compact-image-decode-arena.md#resolution-one-account-in-the-allocator-budget)).
  The pool's ceiling comes from the heap envelope while its slabs spend the allocator budget, so fit
  `sirix.allocator.maxSize` to the hot-image share; a sizing clamp is tracked as
  [#1565](https://github.com/sirixdb/sirix/issues/1565).
