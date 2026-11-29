# Bug: TXN-908 hashed-import baseline exhausts its allocator

- Fix / issue: `fm/sirix-descendant-count-tests`, TXN-908. Separate baseline bug: open;
  the ROLLING bulk-import baseline arm is planned / pending. This tests-before-implementation
  change records the gap; it does not repair production hashing or accept a timed result.
- Symptom: full-size JSON and XML ROLLING bulk-import benchmarks exit 1 with
  `FrameSlotAllocator` exhaustion instead of producing a baseline measurement.
- Trigger: import 1,500,000 three-record items with a 256 MiB allocator and one final commit.
  JSON also fails after reducing record-page and fragment caches to 8 MiB and 4 MiB.
- Root cause: the fixture used the allocator budget to select a 512-page storage epoch.
  Although insertion spills at that bound, the baseline's final hash-repair traversal
  retains modified pages until commit. Its memory requirement exceeds 256 MiB. Merely
  increasing the allocator also increases the derived epoch bound, invalidating the
  eight-epoch workload check.
- Why tests missed it: the benchmark's size check established a workload ratio, but
  did not establish that the baseline could complete that workload.
- Regression test: `DescendantCountWriteBenchmark.bulkImport`, baseline arm,
  `model=JSON,XML`, `variant=rolling`, 1,500,000 items, one single-shot measurement.
  Reproduce with JMH arguments `-p model=JSON,XML -p variant=rolling -f 1 -wi 0 -i 1 -foe true`
  and `-jvmArgsAppend "-Dsirix.bench.txn908.arm=baseline -Dsirix.allocator.maxSize=256M"`.
  Both models fail with exit 1 at 256 MiB, with no measurement. Later smoke runs emitted a
  measurement with exit 0 using 2 GiB. A 600-page async-flush floor still refuses setup because
  the corpus is smaller than eight such bounds (exit 1). These are smoke checks, not timed acceptance.
  The benchmark now sets the same 512-page epoch
  on both arms through the existing test seam and separately budgets 2 GiB of memory.
  Those smoke runs do not close the separate baseline bug or satisfy CONV-302/303. The
  eight-epoch, 1,500,000-item workload and the gate's cases and acceptance bounds remain required;
  no timed run is recorded. Production hashing, allocator code and product cache sizing are unchanged.
- Lesson: distinguish fixture smoke completion from measured acceptance; record a blocked
  baseline as planned / pending instead of claiming the gap is resolved. See the
  `txn908-baseline-memory.md` lesson fragment collected into [LESSONS.md](../LESSONS.md).
