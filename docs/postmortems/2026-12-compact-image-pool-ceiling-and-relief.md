# Bug: the compact-image pool could keep the page frames' memory, and searched its cache for one block

- Fix / issue: [#1565](https://github.com/sirixdb/sirix/issues/1565) (the ceiling),
  [#1564](https://github.com/sirixdb/sirix/issues/1564) (the relief) and what was left of
  [#1503](https://github.com/sirixdb/sirix/issues/1503) (allocation per decode). Requirements:
  [MEM-301](../../spec/MEM-memory-pool.md#mem-301--one-account-for-the-compact-images) and
  [MEM-304](../../spec/MEM-memory-pool.md#mem-304--a-refused-compact-image-lease-costs-a-bounded-number-of-steps).
- Symptom, counted on the engine before the fix:
  - *Ceiling.* With an allocator budget of 256 MiB under a larger heap share, the pool reserved
    230,686,720 B of slabs, 220 MiB. After every image was closed, not one 64 KiB page frame could be
    allocated (704 of them fit beside a pool of 32 MiB), and that lasted until the process ended.
  - *Relief.* One refused lease looked at 1,024 entries where readers guarded all 512 cached images,
    at 513 where all 512 were in use, and at 473 where four images of the refused class stood beside
    448 of another. On decoded HOT leaves, a refused decode of a warm class looked at 4,096 of 4,096.
  - *Allocation.* A relief allocated 448 B per image it evicted from a full class, and 57,536 B when
    it found only guards among 512 images.
- Trigger: a heap larger than twice `sirix.allocator.maxSize`, for the ceiling. A read over more
  distinct compact fragments of one block class than the pool has blocks for, for the relief: from
  then on every decode of that class is refused first.
- Root cause:
  - *Ceiling.* The pool's ceiling was the `HOT_IMAGES` share, a sixteenth of the heap by default,
    while its slabs are charged to the allocator budget and stay charged until shutdown (MEM-302).
    Nothing related the two numbers. The sum of the reservations stayed within the budget, because
    every slab passes the allocator's admission; what broke is that memory nobody used could not
    serve anything else.
  - *Relief.* The pool knows which block it needs and the cache knows which page may go, and neither
    could name the other's object. So the relief asked every cached page, twice when they were in use,
    under the cache's eviction lock, with a capturing lambda and an iterator entry per page. The scan
    began at the front of the map each time, so images there that readers held were passed again on
    every refusal.
  - *Allocation per decode.* The automatic arena per image had gone with the pool
    ([its write-up](2026-11-compact-image-decode-arena.md)); the relief's allocation was what a
    refused decode still added. Part of it, 56 B per image, was not the scan: a HOT leaf shrank its
    side-reference table when it was torn down, and shrinking an empty table allocates a smaller one.
- Fix: the ceiling is the smaller of the share and an eighth of the budget. The page that a block
  holds is recorded on the block, by one store per decode, so a relief walks the blocks of the refused
  class instead of the cache: at most 32 of them, going on where the last relief of that class
  stopped. The page goes the way every evicted page goes (MEM-202: detached and marked under the
  locks, closed after them, by the last guard if a reader holds one), so there is no new scheme for
  freeing memory. A torn-down leaf drops its side-reference table instead of shrinking it.
- Why tests missed it: the pool's tests gave it a share of their own, so none ever met the engine's
  share against a small budget. The relief's work budget had a cached half of sixteen pages and only
  bounded the case in which no block of the class exists, so a cost that grows with the half was
  within it. The allocation lane measured a decode the pool accepts, never one it refuses.
- Regression tests: `CompactImagePoolCeilingTest`, `CompactImageBudgetProperty`,
  `CompactImageReliefWorkBudgetTest`, `CompactImageReliefProperty`,
  `CompactImageReliefConcurrencyTest` with
  `./gradlew :sirix-core:test --tests '*CompactImage*'`, and
  `CompactImageReliefAllocationBudgetTest` with `./gradlew :sirix-core:zeroAllocationBudgetTest`. On
  the code before the fix the first two, the three new cases of the third and all of the last failed
  with the numbers above. The relief property and the concurrency test need the entry the fix adds, so
  they have no run before it.
- Lesson: see [the ceiling and relief lesson](../LESSONS.md).
