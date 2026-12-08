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
  `sirix.cache.recordPage` and `sirix.cache.recordPageFragment` are now optional maximum caps,
  unset by default; a set `sirix.cache.recordPage` also caps the HOT caches at a quarter of it, as
  before. A cap is enforced on every put and load: a cache no longer drifts up to 10% over it. The
  `sirix_*_cache_max_bytes` gauges report `0` for a cache without a cap, and so does the startup
  log's line of frame cache caps
  ([MEM step 2](spec/MEM-memory-pool.md#requirements--step-2-one-frame-budget-in-the-buffer-manager)).
