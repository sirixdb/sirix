# Bug: the leaf cache was walked from end to end for every leaf of a split

- Fix / issue: `ShardedPageCache.containsPage`, `HOTLeafPage.setLastCacheKey`, `CacheablePage.neverCached`
  ([MEM-205](../../spec/MEM-memory-pool.md#mem-205--a-page-that-no-cache-admitted-is-not-searched-for)); found on
  2026-12-31 by a profile of the branch of the 1.0 format against main, before any timing. Main has the same walk.
- Symptom: the publication of 200 changed records into temporal aggregates over 20,000 rows took 11.7 % more
  instructions than on main (368 → 412 million, three counts), although it stores a third of the bytes. No answer was
  wrong.
- Trigger: a write transaction that splits index leaves while the cache of index leaves holds many pages. Every half
  of a split is retired once.
- Root cause: before the transaction log frees the frame of a leaf it asks the leaf cache whether the cache still
  holds that leaf. `containsPage` answered fast only for a page that is cached under the key it remembers. A leaf that
  a split made in the transaction was never cached and remembers no key, and for it the cache walked every entry
  (`ConcurrentHashMap.containsValue`) to find that it is not there. In one publication main walked 7.0 times over
  21,394 entries, 10 of its 447 million instructions. The branch stores aggregate parts in leaves of at most 4,128
  bytes: 15.4 splits for 5.6, 16.1 walks over 37,834 entries, 38 of 475 million. Without the walk both builds need 437
  million. No walk ever found its page; 15.5 of the 16.1 were for a leaf that no cache had ever held.
- Why tests missed it: the answer of the cache was right, and nothing counted the walk. The earlier repair of the same
  method made the answer fast for the page a commit's teardown asks about, which is cached; nobody asked which page
  a split asks about.
- Regression test: `ShardedPageCacheTest.aPageThatNoCacheAdmittedIsNotSearchedFor` and
  `aPageThatWasCachedOnceIsStillSearchedFor`, `HOTTraversalResolutionTest.aLeafMadeInTheTransactionIsReleasedWithoutAWalkOfTheCache`
  and a bound in `TemporalAggregateMaintenanceWorkBudgetTest`, with the new counter
  `ShardedPageCache.membershipWalks()`. Without the change the first two count one walk where none is allowed, and the
  three fixtures of the budget count 12, 18 and 21 walks for 4, 5 and 5.
- After the change, counted in all threads of the program in one job: one publication of 200 records takes 374.8 million
  instructions on main, 415.1 million without the change and 353.7 million with it; one of a single record 6.96, 6.62
  and 6.63 million. The stored bytes are the same with and without it.
- A second fault, in the first form of this change: the admission was a field of its own in `HOTLeafPage`, and
  every leaf object grew from 784 to 792 bytes. `HOTLeafCodecAllocationTest.noOperationAllocatesMoreThanTheSlotFormDid`
  refused it in the first GitHub run (operation 5, a leaf made for each insert: 792 bytes for a bound of 784); it had
  not been run before the push, only the tests of the cache. The admission is now the first value of the key field,
  which a leaf has already: a reference that no cache uses as a key, replaced by the first key and never set again.
- Lesson: see the fragment `leaf-cache-walk-for-fresh-leaves.md` in [lessons.d](../lessons.d/README.md).
