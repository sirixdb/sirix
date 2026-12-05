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

The fix moves the load out of the map. `getOrLoadAndGuard` takes a monitor chosen by the key's hash
from 4,096 stripes, looks the key up again, runs the loader, and only then publishes the page with
`compute`, whose function no longer reads or allocates anything. A key is still loaded by one thread
at a time, and the other threads still take the page that thread published. Eviction takes no load
monitor, and no compute function takes the eviction lock or a load monitor, so the order is always
load monitor, eviction lock, bin lock.

One behaviour is new. A page published under the same key by another path while the loader ran now
wins, and the cache retires the loaded page unless it is the published instance; inside `compute`
that interleaving could not happen. `aPagePublishedDuringTheLoadWins` and
`aLoadedPagePublishedDuringItsLoadStaysOpen` specify both outcomes, `aKeyIsLoadedOnce` the single
load, and `aFailedLoadLeavesNothingBehind` that a failed load releases its monitor.

`ShardedPageCache.get(key, mappingFunction)` still runs its function inside `compute`. No frame cache
is read through it, and its documentation now forbids a function that allocates frames.
