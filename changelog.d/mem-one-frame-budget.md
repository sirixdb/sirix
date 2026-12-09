---
section: Changed
---
- **The page caches share one memory budget** — the record-page, record-fragment and HOT leaf caches
  no longer have fixed shares of the allocator budget (50%, 18.75% and 12.5%). Each may grow until
  together they fill the frame budget, so a workload that reads only records, or only an index, can
  use all of it. When the allocator refuses a request the caches evict unguarded pages, each in
  proportion to the memory it holds and by its own clock, so no cache is emptied while another holds
  the unused bulk, and only what the request is short of, rounded up to 2 MiB, instead of a quarter
  of every cache.
  That relief is now their only reclamation: a cache without a cap no longer gets a background
  clock-sweeper thread, which had nothing left to defend, so a database starts four fewer of them and
  `sirix.clockSweeper.highWaterPercent` reaches only the caches that keep a cap.
  A cached complete HOT leaf keeps about 4 KiB of Java heap beside its 64 KiB frame, and 144 bytes
  more per side reference; with no cap of its own that heap grows with the leaves the frame budget
  admits — roughly 0.8 GiB at the default allowance — so size `-Xmx` for an index-heavy workload.
  No frame cache can be capped on its own any more: `sirix.allocator.maxSize` sizes the one budget.
  That property is the allowance of a database the process creates, and is persisted with it, and the
  allowance of a process that initializes the allocator before opening a database; a process whose
  first allocator use is opening an existing database keeps that database's persisted allowance, and
  setting the property does not change it.
  **`sirix.cache.recordPage` and `sirix.cache.recordPageFragment` are removed, and startup fails
  when one of them is set**; remove them from launch scripts. The `sirix_*_cache_max_bytes` gauges
  of these caches report `0`, and so does the startup log's line of frame cache caps
  ([MEM step 2](spec/MEM-memory-pool.md#requirements--step-2-one-frame-budget-in-the-buffer-manager)).
