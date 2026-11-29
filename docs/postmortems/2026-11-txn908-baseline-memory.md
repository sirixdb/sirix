# Bug: TXN-908 hashed-import baseline exhausts its allocator

- Fix / issue: `fm/sirix-descendant-count-tests`, TXN-908 benchmark configuration.
- Symptom: full-size JSON and XML ROLLING bulk-import benchmarks exit 1 with
  `FrameSlotAllocator` exhaustion instead of producing a baseline measurement.
- Trigger: import 1,500,000 three-record items with a 256 MiB allocator and one final commit.
- Root cause: the fixture used the allocator budget to select a 512-page storage epoch.
  Although insertion spills at that bound, the baseline's final hash-repair traversal
  retains modified pages until commit. Its memory requirement exceeds 256 MiB. Merely
  increasing the allocator also increases the derived epoch bound, invalidating the
  eight-epoch workload check.
- Why tests missed it: the benchmark's size check established a workload ratio, but
  did not establish that the baseline could complete that workload.
- Regression test: `DescendantCountWriteBenchmark.bulkImport`, baseline arm,
  `model=JSON,XML`, `variant=rolling`, 1,500,000 items, one single-shot measurement.
  Both models failed with exit 1 before the fix and emitted a measurement with exit 0
  afterward. A 600-page async-flush floor still refuses setup because the corpus is
  smaller than eight such bounds (exit 1). These are smoke checks, not timed acceptance.
  The benchmark now sets the same 512-page epoch
  on both arms through the existing test seam and separately budgets 2 GiB of memory.
  Production hashing, resource defaults, corpus size and acceptance bounds are unchanged.
- Lesson: budget the baseline's peak memory independently of the spill threshold;
  verify full-size baseline completion before recording a comparison. See the
  `txn908-baseline-memory.md` lesson fragment collected into [LESSONS.md](../LESSONS.md).
