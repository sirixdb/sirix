# Bug: a HOT leaf was freed while a reader held a guard on it

- Fix / issue: found by model checking the page guards; `HOTLeafPage.releaseGuard`.
  Requirements: [MEM-104](../../spec/MEM-memory-pool.md#mem-104--release-protocol-and-reader-safety),
  [TXN-201](../../spec/TXN-transactions-durability.md#txn-201--snapshot-reads).
- Symptom: two, both without an error.
  - A reader gets the bytes of another page: a wrong answer of an index.
  - **A commit loses index entries for good.** With `SLIDING_SNAPSHOT`, the default, a commit reads the
    oldest fragment of a leaf under a guard and carries its entries into the page it writes. From a freed
    fragment it reads other keys, finds nothing to carry and drops the fragment. The new revision and all
    later ones lack those entries; older revisions still have them. The commit reports success.
- Exposure: a race of a few instructions, never reported from use. The wrong read is also in the released
  betas (1.0.0-beta5 and beta7 were checked). The loss by a commit is not: they do not read a commit's
  fragments from the cache. An index that lost entries is repaired by building it again; the documents
  themselves are not affected.
- Trigger: reader A gives the last guard of a leaf back. Before A looks at the orphan mark, B (a reader or
  a commit) takes a guard, and the leaf is retired: by an eviction that saw the count at zero, by a
  writer that takes the page over, or by a cache sweep.
- Root cause: `releaseGuard` decremented the count and then read the mark, and concluded "count zero and
  retired" from two observations at different times. The invariant is: a leaf may be freed only when the
  count is zero *after* the mark is set, because only then can no new guard succeed. The side map of the
  leaf had the same order on its own reader count (`tryReleaseRetiredSideReferences`): a map could be
  cleared under an unguarded reader, whose stamp then rejects what it read.
- Why tests missed it: the tests of guards ran one order after the other, or many threads whose reads were
  not compared with what the page must hold. No test let a second guard and a retirement fall between
  two instructions of a release.
- Regression test: `HOTLeafGuardRetireRaceTest` in `:sirix-core:test`, one test for each count. On the
  unfixed code they fail in round 120 and round 205,250 of 2,000,000; fixed, 5,000,000 rounds pass. The
  loss by a commit was shown once with a pause between the two instructions in a copy of the class: all
  entries of the oldest fragment were gone after a reopen, and with the fix none.
- Other counted owners, checked for the same order: `KeyValueLeafPage` counts and marks under one monitor;
  `HOTMiniPage` keeps both in one word; `HOTLookupCache` holds no pages; `MMStorage` counts under its
  lock; `RegionTable`, `DerivedCacheBudget.Entry` and `RecordPagePrefetcher` take no new claim once the
  count is zero, or count again behind the mark.
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/hot-leaf-freed-under-a-guard.md).

An ordinary release does the same work as before: the count is read again only behind the mark. Leaving
the side map got cheaper by one failing compare-and-set.
