# Bug: a detached page was handed to a copy-on-write as its own

- Fix / issue: this branch (`fm/sirix-unified-pool-step2`), PR
  [#1578](https://github.com/sirixdb/sirix/pull/1578); regression introduced in the same branch by
  the change that moved the physical close out from under the cache locks
  ([write-up](cache-load-relief-reentrancy.md)).
- Symptom: `HOTLeafWriterGuardTest.abstractIndexWriterRejectsLateGuardEvictionAndReloadsByIdentity`
  failed with `NullPointerException: Cannot invoke "HOTLeafPage.markAllEntriesDirty()" because
  "modifiedLeaf" is null` — the writer copied the leaf eviction had just retired instead of
  reloading the current one. It failed on both Linux lanes of
  [run 48840349613](https://github.com/sirixdb/sirix/actions/runs/48840349613) and passed on the
  developer machine, because which thread wins a lock handoff decides it. In production the symptom
  is worse than a null: the writer registers the retired page as a `PageContainer`'s complete page,
  and its own guard release then frees that page's frames under the transaction-intent log that now
  owns it.
- Trigger: a HOT-leaf copy-on-write whose guard is acquired after an eviction has observed the page
  unguarded. `AbstractHOTIndexWriter.cowHOTLeafForModificationUnpoisoned` guards the leaf, calls
  `removePage` to take it out of the shared cache, and then asks `isOrphaned()` whether the eviction
  got there first. No special input is needed; the race is one eviction concurrent with one write.
- Root cause: the broken invariant is that a page the cache has detached must be observably dead to
  anyone who sees the mapping gone. An eviction is two steps — detach the mapping and the charge,
  then destroy the page — and MEM-202 requires the destroy to happen after the eviction lock is
  released, because closing takes the page's monitor and the monitor of its region table. The orphan
  mark travelled with the destroy, so for the length of the deferred close the page was unmapped and
  not yet marked. `removePage` reports that state as "no mapping owns this page", which is also what
  it reports for a page the caller legitimately owns, so the writer read a page under destruction as
  its own. `HOTLeafPage.markOrphaned()` could not be used to close the window because it was a
  byte-for-byte duplicate of `close()` and tore the page down itself, which is exactly the monitor
  the cache locks must not reach.
- Second defect, in the fix itself: publishing the mark before the close invalidated the two
  `if (!page.isClosed()) page.retire()` gates that performed the deferred teardown. They used
  `isClosed()` as a proxy for "already torn down", which held only while the mark and the close were
  one step. `HOTMiniPage` keeps no frame, so its `close()` is nothing but the mark and both share one
  sign bit: once the cache marked such a page, its own gate read the page as closed and skipped the
  retirement it still owed, dropping the page's teardown hook and any failure it raises.
  `HOTResidencyCleanupTest.sweepsContinueAcrossResidenciesAndMiniPagesAfterFailures` caught it on the
  `all` scope — a mini page's retirement failure stopped reaching the sweep's aggregated error. The
  gates are gone rather than taught to spot the cache's own mark: `retire()` is idempotent on every
  page type, so the check protected nothing and cost a dropped teardown.
- Third defect, also in the fix: the early mark closed the window in production but not in the test
  that reproduced it. `HOTLeafWriterGuardTest`'s leaf double stubs `retire()` and left
  `markOrphaned()` a no-op, which was accidentally faithful while the two were one step — the
  double's orphan bit arrived with the only method the cache ever called on a detached page. Once
  the detach published the mark by itself, the double still orphaned only in the deferred `retire()`,
  after the eviction lock was released, so the writer's `isOrphaned()` check raced that retirement
  exactly as before the fix. The test failed again on
  [run 48896325367](https://github.com/sirixdb/sirix/actions/runs/48896325367) with the identical
  null on the lane that lost the handoff, while the `ubuntu-24.04-arm` lane of the same commit
  passed — a disagreement between two lanes over one commit, which places the remaining defect in
  the ordering rather than in the production path. The double now marks from `markOrphaned()`,
  as all three real page types do, so the bit is set inside the detach's `map.compute` and the
  writer's `removePage` cannot reach the eviction lock before it is visible.
- Why tests missed it: the interleaving was covered, but only probabilistically. The guard test pins
  every step up to the handoff with latches and then races the writer's `removePage` against the
  evictor's retirement; whichever thread the scheduler picks decides the result, so the test passes
  on a machine where the evictor runs on. Nothing asserted the ordering itself, and no test observed
  the cache from inside the window the deferred close opens. A fake of the page lifecycle hid the
  rest: implementing only the methods the pre-split code happened to call made the double's own
  teardown atomic, so it could not express the state the split created.
- Why the mutation lane did not catch it either: both early marks survived the pull request's
  changed-line run (`SURVIVED | ShardedPageCache$DeferredRetirements | deferRetire | 301 | removed
  call to markOrphaned`, and the same for `deferEvicted`), and so did the two
  `NodeStorageEngineReader.getPageFragments` calls to `ensureAllChunks`. All four are detected by a
  test the lane never ran: selection takes the name-matched `<Class>Test` plus the CONV-204
  associations of the file, and `DetachedPageOrphanHandoffTest` and `LazyFragmentMaterializationTest`
  were in neither. CONV-201 calls that a selection miss, to be resolved by an association rather
  than a disposition, so `.github/mutation-test-associations.toml` now associates them with
  `io.sirix.cache.ShardedPageCache` and `io.sirix.access.trx.page.NodeStorageEngineReader`. A new
  suite whose name does not begin with the class it pins is invisible to the lane until it is named
  there.
- Regression test: `DetachedPageOrphanHandoffTest` parks the deferred retirement of a detached page
  at its ENTRY — before `CacheablePage.retire()`'s own `markOrphaned()`, so an orphan bit the main
  thread sees while parked can only come from the detachment — and asserts that `removePage` reports
  no mapping for a page that is already orphaned. The park has to sit there: `retire()` is the
  cache's first call on a detached page after it releases the lock, and parking one step later,
  inside `close()`, lets the default's own mark satisfy the assertion with no early mark at all. One
  case drives relief's clock eviction and a second the put that displaces a mapped page — the
  cache's two deferral paths — and a third asserts the complementary half, that a page taken out of
  a live mapping is handed over neither orphaned nor closed and stays guardable, so the invariant
  cannot be met by orphaning every page that leaves. `./gradlew :sirix-core:test --tests
  'io.sirix.cache.DetachedPageOrphanHandoffTest'` fails with either early mark removed ("a page
  relief detached must be orphaned by the time removePage reports no mapping ==> expected: <true>
  but was: <false>", and the same for the displacing put) and passes with both in place. Each early
  mark is pinned by one case and only that case, so either mutant alone is caught. The end-to-end
  reproduction stays `HOTLeafWriterGuardTest`'s
  `abstractIndexWriterRejectsLateGuardEvictionAndReloadsByIdentity`, which the mark makes
  deterministic only once that test's leaf double publishes the bit from `markOrphaned()` as the real
  page types do: the writer's `removePage` can then only reach the eviction lock after the detach
  that holds it has published the bit. Delaying the deferred retirement by 300 ms, so the writer
  always wins the handoff, turns the race into a decision — the test fails with the identical null
  while the double leaves `markOrphaned()` unstubbed and passes once it marks.
- Lesson: see [`lessons.d/detached-page-orphan-handoff.md`](../lessons.d/detached-page-orphan-handoff.md),
  destined for [LESSONS.md](../LESSONS.md) (see the
  [fragment convention](../../changelog.d/README.md)).
