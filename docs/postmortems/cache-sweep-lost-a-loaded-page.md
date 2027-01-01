# Bug: the cache sweep of a resource lost a page that was loaded beside it

- Fix / issue: found by model checking the caches; `BufferManagerImpl.clearCachesForResource` and
  `clearCachesForDatabase`. Requirements:
  [MEM-201](../../spec/MEM-memory-pool.md#mem-201--one-frame-budget-no-per-cache-caps),
  [MEM-108](../../spec/MEM-memory-pool.md#mem-108--no-page-frame-starvation).
- Symptom: a frame of 4 to 256 KiB stays taken until the process ends, for each page hit. No wrong answer
  and no lost data. Enough of them would end in the starvation MEM-108 excludes. Never reported from use.
- Trigger: readers of a resource while its caches are swept: after the rollback of a writer that had
  already flushed pages, or readers of a sibling resource while the caches of the database are swept.
- Root cause: the sweep looked a page up, retired it and then removed its *key*. A reader in between
  finds the page retired, loads a fresh one and maps it under the same key; the removal unmaps that one
  without retiring it. The invariant is: whoever unmaps a page retires exactly that page.
- Why tests missed it: the same fault had been found and repaired twice, in `TransactionIntentLog.put` and
  in the sweep of the HOT caches, each time only where it was seen. The sweep tests hold pages, but load
  none while a sweep runs.
- Regression test: `ResourceSweepRacingLoadTest` in `:sirix-core:test`, for both sweeps and both caches.
  It stops the sweep at the monitor of the page it retires and loads the key meanwhile. All four cases
  fail before the fix, each time, and pass after it.
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/cache-sweep-lost-a-loaded-page.md).

The sweep now takes the page out with `removeAndGet` and retires what it got, as the HOT sweep does. Found
on the way: `NodeStorageEngineWriter.closeOrphanedPage` asked the record cache for a page under its page
number instead of its storage key, so it never found one. Nothing was to be found there either, since the
transaction log unmaps every page it takes over; the lookup is gone.
