# Bug: a revision issued again after a truncation was read with the removed revision's state

- Fix / issue: this change, found while attacking
  [#1687](https://github.com/sirixdb/sirix/pull/1687); requirement
  [TXN-404](../../spec/TXN-transactions-durability.md#txn-404--explicit-truncate).
- Symptom: after `truncateTo(r)` and a new commit, reads of revision `r + 1` mixed the new content with
  what the process remembered of the removed revision `r + 1`:
  - the path summary, and with it the REST route `pathSummary`, listed the removed paths;
  - a member or element with a name the removed revision did not have was read with an empty name;
  - a query answered from a projection returned the removed revision's result (160 instead of 67);
  - a query compiled by a chain that had answered over the removed revision returned that result.
- Trigger: read a revision, truncate it away, commit once, read the same number again in the same
  process. No crash and no concurrency is needed. A new process reads the right content, since
  nothing wrong was stored.
- Root cause: a truncation hands the number of a removed revision to the next commit. State keyed by
  a revision number is therefore valid only until the next truncation. The truncation dropped the
  pages, the dictionaries' records, the index controllers and the path-class sets of `JsonPCRCollector`,
  but four caches that carry the same kind of key were not part of the list: `PathSummaryCache`,
  `NamesCache`, `ProjectionIndexCatalog` and the executors of `StoreBoundExecutorCache`.
- Why tests missed it: the truncation tests compare the history and the bytes after a cold open, or
  read a cache that had been repaired before. No test read a revision before it was removed and again
  after its number was issued to other content.
- Fix: `BufferManagerImpl` drops the path summaries and names of the resource or database with its
  pages. The step that forgets the removed index catalogues also drops the resource's entries of
  `ProjectionIndexCatalog`; columns of older revisions are decoded again at their next use. The executor key carries the incarnation id, which a
  truncation and a replacement change (FMT-209).
- Siblings, read and found covered: `RevisionInfo`, `RevisionFileData`, revision roots, `JsonPCRCollector`,
  index catalogues and controllers, `ValidTimeReadCache` (generation of the HOT lookups),
  `ValidTimeRangeCache` (controller identity), `ProjectionBlobCache` and the open-row-group merges
  (content hash). `StatisticsCatalog` can keep a histogram of the removed revision until it expires; it
  steers the choice of a plan and never the answer.
- Not covered: a reader that works on a removed revision while the truncation runs can store what it
  derived after the caches were cleared. TXN-404 excludes such readers by refusing the truncation, which
  the code does not do yet ([#1620](https://github.com/sirixdb/sirix/issues/1620)).
- Regression test: `ReissuedRevisionCacheTest` (JSON and XML, paths and names, scope of the sweeps),
  `ReissuedRevisionQueryTest` (chain and projection) and `RestPathSummaryHistoryProperty` (random
  histories with truncations through the REST route). Each fails before its part of the fix.
- Lesson: [row](../lessons.d/truncation-kept-derived-state.md) for `../LESSONS.md`.
