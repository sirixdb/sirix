# Bug: allocator relief re-entered the cache that was loading a page

- Fix / issue: found and fixed while implementing MEM-201 and MEM-202
  ([memory pool, step 2](../../spec/MEM-memory-pool.md#requirements--step-2-one-frame-budget-in-the-buffer-manager));
  `ShardedPageCache.getOrLoadAndGuard`.
- Symptom: two failures of one page load. (a) The loaded page was handed to its reader, but
  afterwards the cache did not find it under its key while the cache's weight still counted it: the
  page could never be evicted, so its frame stayed committed until the cache was cleared. (b) The
  loading thread and a thread evicting from the same cache waited for each other for ever. Neither
  was reported from use: with fixed cache shares the allocator almost never refused a load. With one
  shared frame budget a refused load is routine once the budget is full, so both would have been.
- Trigger: a page load through `getOrLoadAndGuard` whose frame the allocator refuses. The pressure
  listener then evicts from the caches on the loading thread, also from the cache that is loading.
  For (a) that eviction removes the last entry of the hash bin the loading key belongs to; two keys
  with the same hash code, one cached and one loading, always do it. For (b) another thread holds
  the cache's eviction lock and its eviction reaches an entry of that bin.
- Root cause: the loader ran inside `ConcurrentHashMap.compute`. A compute function may not update
  another mapping of its map, and it runs under the lock of its key's bin. The nested eviction
  removed the entry the outer compute had already walked past, and the outer compute then linked the
  new mapping behind that removed entry; the JDK reports a recursive update only for some shapes of
  it, and not this one. The lock order was also reversed: the loading thread took the bin's lock and
  then the eviction lock, an evicting thread the eviction lock and then the bin's lock.
- Why tests missed it: every test of relief called the eviction from the test thread, never from a
  loader, and the MEM-202 scenarios drive the pressure listener directly. A refusal inside a load
  needs a frame budget that the caches have filled, which their fixed shares prevented.
- Regression test: `ShardedPageCacheLoadReliefTest`, in `:sirix-core:test`.
  `byteReliefOfALoadKeepsTheLoadedPage` and `slotReliefOfALoadKeepsTheLoadedPage` load one key while
  a key with the same hash code is cached, and relieve from the loader;
  `reliefDoesNotWaitForARunningLoad` runs another thread's relief while the load is in flight. With
  the loader put back inside `compute` the first two fail because the loaded page is not found under
  its key, and the third because the other thread's relief does not finish within 20 seconds; all
  three pass with the fix. A probe with random keys lost 365 of 200,000 loads into a cache of 200
  pages before the fix and none after it.
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/cache-load-relief-reentrancy.md):
  nothing that can allocate runs inside a cache map's compute, and a callback that any allocation
  can trigger is tested from inside the deepest lock an allocating caller holds.

The fix moves the load out of the map. `getOrLoadAndGuard` takes a lock chosen by the key's hash
from 4,096 stripes, looks the key up again, runs the loader, and only then publishes the page with
`compute`, whose function no longer reads or allocates anything. A key is still loaded by one thread
at a time, and the other threads still take the page that thread published. Eviction takes no load
lock, and no compute function takes the eviction lock or a load lock, so the order is always load
lock, eviction lock, bin lock. A page's region table is allocated from under that table's monitor,
which the refused thread therefore holds when it enters relief: the monitor precedes all three, and
neither relief nor any compute function may take it. The follow-up below is where that was broken.
A page's own monitor sits in the same place for the same reason — a page derives a region and
allocates its payload under it — and there the order is still inverted: retiring an evicted page
closes it under the eviction lock, and that close takes the page monitor. It predates one shared
budget, closing it means moving the physical close out of the eviction lock or the allocation out of
the page monitor, and MEM-202's Gap/note carries it as an open point.

One behaviour is new. A page published under the same key by another path while the loader ran now
wins, and the cache retires the loaded page unless it is the published instance; inside `compute`
that interleaving could not happen. `aPagePublishedDuringTheLoadWins` and
`aLoadedPagePublishedDuringItsLoadStaysOpen` specify both outcomes, `aKeyIsLoadedOnce` the single
load, and `aFailedLoadLeavesNothingBehind` that a failed load releases its lock.

`ShardedPageCache.get(key, mappingFunction)` still runs its function inside `compute`. No frame cache
is read through it, and its documentation now forbids a function that allocates frames.

## Review follow-up: the winner's guard outlived a failed retirement of the loser

- Fix / issue: found reviewing the change above; same method, the new "a page published meanwhile
  wins" branch.
- Symptom: a load whose losing page could not be freed threw, leaving the winning page in the cache
  with a guard nobody held. `evictAtClockHand` and `evictOneFrameOfClassPass` skip a guarded entry
  for ever, so that page's frame could never be returned — and under one shared budget (MEM-201) the
  loss is taken from every other cache's share.
- Trigger: the loader returns its page after another path published a live page under the same key,
  and retiring the loser fails. `HOTLeafPage.releaseMemory` deliberately rethrows a frame-releaser
  `Error`, which is the failure mode the retirement collector and the sweeper's catch exist for.
  Reached from `NodeStorageEngineReader.adoptFragmentBatch`, `handoffCachedHOTLeaf` and
  `adoptChainFragment`, and through `HOTFragmentCache.cacheFor` from both HOT halves.
- Root cause: the guard-release before the throw was conditional on `candidateGuarded`, which is set
  only when the loaded page is the one that got published. The winner of the race is guarded inside
  `compute` on the hit path, where that flag stays false, so the release was skipped exactly in the
  branch the change added. The condition is now "a page this call will not hand to anybody", the same
  `page != null` test the budget-enforcement failure below it already used.
- Why tests missed it: the published-page-wins scenario and the retirement-failure scenarios existed
  separately. Neither crossed them, and a leaked guard is invisible to a test that only reads the
  mapping back.
- Regression test: `ShardedPageCacheLoadReliefTest.aLoadThatCannotRetireItsLoserLeavesTheWinnerEvictable`
  publishes a page under the key from inside the loader, returns a loser whose close fails, and
  demands that the winner carries no guard and is still evicted by relief; it fails before the fix on
  the guard count. `aLoadedPageThatCannotBeGuardedIsRetired` keeps the other side of the condition
  honest: when the loaded page cannot be guarded, nothing is published or charged and its retirement
  failure is what the caller sees.
- Lesson: [the fragment](../lessons.d/undelivered-page-guard.md) — every guard a method takes is
  either handed to the caller or released on every path that does not return it.

## Review follow-up: the eviction callback took a region table's monitor

- Fix / issue: found reviewing the change above; `ShardedPageCache.evictAtClockHand`.
- Symptom: a thread building a region on a cached page and a thread relieving a byte shortfall waited
  for each other for ever. Every allocation refused afterwards queued behind the same eviction lock,
  so the pool stopped handing out frames process-wide.
- Trigger: a reader materializes a region of an unguarded cached record page — a column scan pins the
  page's table with `tryRetain()` and reads a region through the optimistic fence instead of a guard
  — and the pool refuses the frame for it, while another thread's relief reaches that same page.
- Root cause: `evictAtClockHand` read `getActualMemorySize()` to report what it freed. For a record
  page that calls `RegionTable.retainedFootprintBytes()`, which was `synchronized`, so the eviction
  callback took the table's monitor while holding the eviction lock. A region materializer holds that
  monitor across its allocator request, and a refused request enters relief, which wants the eviction
  lock: the two orders are opposite. `RegionTable.releasesFrameOfClass`, the probe slot relief calls
  under the same lock, was `synchronized` for the same reason, and the admission paths read the size
  inside `compute`, under a bin lock.
- Why tests missed it: every relief and admission test held no page lock. The scenarios that do hold
  the table's monitor — materializing a deferred region — never ran against a full pool, because that
  needs one shared frame budget the caches have filled.
- Regression test: `ReliefUnderRegionTableMonitorTest` caches a lazily loaded record page, retains its
  region table from a second thread as a scanning reader does, holds the table's monitor there, and
  requires byte relief, slot relief and both admission paths to finish within a bounded wait. Each
  waits for ever before the fix.
- Lesson: [the fragment](../lessons.d/relief-takes-no-page-lock.md) — a pressure listener runs on the
  thread the allocator refused, so nothing it reaches may take a lock that an allocating thread holds.

The fix stops the cache reading page state under either lock. Relief reports the frame part of the
charge it removes for the entry, which is the amount the cache's frame bytes drop and is what MEM-202
now specifies; before, relief reported a live figure while the weight dropped by the recorded charge,
so the two could disagree. The two reads the caches still perform on a region table — its retained
footprint and its size-class probe — are lock-free, over fields the mutators maintain under the
monitor, as `nonFrameRetainedBytes` already was. A reader can see a figure one update old, which is
what admission charges anyway.
