# Findings: readers against the removal of pages from memory

Three faults, in the order of the harm they do. Each has a test that fails on the unchanged product
code of the storage base. The same tests, run with the compiled classes of `origin/main` (`266721b0`),
fail there too. No product code was changed. The repairs below were tried on patched classes outside the repository only.

## F3 — A HOT leaf is freed while a reader holds a guard on it

**In plain words.** Two readers use the same index page. The first gives its guard back: the count goes
to zero. Before it looks whether the page has been retired, the second reader takes a guard, and that
succeeds. Now another thread retires the page: eviction, or a writer that takes the page over. The first
reader goes on, sees the mark, remembers "my count was zero" and frees the page. The second reader now
reads the bytes of whatever gets the frame next.

| | |
|---|---|
| Code | `HOTLeafPage.releaseGuard`: the count is decremented, then the orphan mark is read, and the count is not looked at again |
| Model | `PageGuards` with `Kind = "hot"`: `MC_hunt_guards_hot_retire` and `MC_hunt_guards_hot_evict` (a retirement only after the count was seen at zero, as the clock does) both violate `NoFreeWhileHeld` |
| Test | [HOTLeafGuardRetireRaceTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafGuardRetireRaceTest.java): fails after 2 to 907 rounds in five of five runs; the second reader reads `bytes of another index` for `value of the first leaf` |
| Requirement | MEM-104, TXN-201 |
| Wrong answer | Yes, without an error: a guarded read is not validated by a stamp |
| Data loss | Possible by reading the code, **not reproduced**: `VersioningType.combineHOTLeafPagesForModification` copies entries out of guarded cached fragments into the page that is written, so a wrong copy would reach the disk |
| Needs | No misuse: two readers of one index page and an eviction or a take-over. The window is a few instructions, so it is rare |
| On main | Yes: the test failed in round 1,641 |
| Smallest repair | Look at the count again after the mark: `remaining == 0 && isOrphaned && guardCount.get() == 0`. Once the mark is set no new guard succeeds, so a zero read after it is final; a later holder frees the page itself. One volatile read, only for retired pages. In the model `MC_guards_hot_repaired` finds no error; with patched classes 5,000,000 rounds pass |

`KeyValueLeafPage` does the same work under its monitor and has no such window (`MC_guards_record`).

## F2 — Closing a session while one of its readers runs corrupts guards, also those of other sessions

**In plain words.** One thread closes a session while another still moves a cursor of it. Both give back
the same `PageGuard` object. Its `closed` flag is a plain field, so both can pass the test and the count
goes down twice: the second time it takes the guard of an uninvolved reader of another session. That
page can then be freed under a reader that did everything right. In the other direction, the running
reader takes new guards after the close has given back the old ones, and nobody ever returns those.

| | |
|---|---|
| Code | `PageGuard.close` (test, then set); `AbstractNodeReadOnlyTrx.close` and `NodeStorageEngineReader.close` give the guard back first and mark themselves closed last; `AbstractResourceSession.closeQuiescent` closes readers without waiting for a running read |
| Model | `SessionClose`: `MC_hunt_close_steal` violates `BystanderKeepsItsPage`, `MC_hunt_close_leak` violates `ClosedHoldsNothing` |
| Tests | [SessionCloseDuringReadTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringReadTest.java). `aSessionClosedDuringAReadHoldsNoPage` fails within the first closes; `aCloseTakesNoGuardOfAReaderOfAnotherSession` after some hundred to some thousand; `aReaderOfAnotherSessionKeepsItsAnswersWhenASessionIsClosed` with `-Dsirix.sessionClose.rounds=80000` after about ten thousand. The control without a running read passes |
| Requirement | JAPI-104 (sharing a session does not change what another transaction sees), JAPI-103, TXN-201, MEM-104 for the lost guard; MEM-108, MEM-201 for the guards that stay |
| Wrong answer | Yes, without an error, for the uninvolved reader: `value 898, parent 1, right sibling 901` became `value -6811813085158.2, parent 902, right sibling -1` |
| Data loss | None seen; the store on disk is not touched by a read |
| Lasting cost | Up to four guards per close stay for the life of the process; their pages can never be evicted |
| Needs | A session shared by two threads and closed while the other reads. The closing thread itself uses the transaction against JAPI-104, but the reader that suffers does not |
| On main | Yes: all three tests failed, the one for the wrong answer after 15,120 closes |
| Smallest repair | (a) Set the flag of `PageGuard` with one compare-and-set. With patched classes the two tests of the lost guard pass, and `aSessionClosedDuringAReadHoldsNoPage` still fails. It costs one uncontended compare-and-set per guard. (b) For the guards that stay: after taking a guard, look whether the transaction is being closed and give it back, or let the close wait for the running operation. The model with a waiting close (`MC_close_coordinated`) has no error |

Seen once in some 100,000 closes and not reproducible at will, so not counted on its own: the close
fails with a `NullPointerException` in `NodeStorageEngineReader.closeCurrentPageGuard`, because the
reader clears the field that the close has just tested. Repair (b) with a waiting close removes it.

## F1 — The sweep of a resource or database loses the frame of a page loaded beside it

**In plain words.** The sweep looks a page up, retires it and then removes its key. A reader that comes
in between finds the page retired, loads a fresh one and puts it under the same key. The sweep removes
that fresh page from the cache without retiring it. When its reader is done, it is neither in the
cache nor freed.

| | |
|---|---|
| Code | `BufferManagerImpl.clearCachesForResource` and `clearCachesForDatabase`, for record pages and for fragments. The HOT caches there and `TransactionIntentLog.put` already use `removeAndGet`, with a comment that names this very fault |
| Model | `CacheSweep`: `MC_hunt_cache_sweep` violates `NoLostPage` |
| Test | [ResourceSweepRacingLoadTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/cache/ResourceSweepRacingLoadTest.java): four of four variants fail, each time |
| Requirement | MEM-201; many of them end in the starvation that MEM-108 excludes |
| Wrong answer, data loss | No |
| Lasting cost | One frame (4 to 256 KiB) per hit until the process ends; also the charge of its overflow values until the FIFO reaches them |
| Needs | Readers of the resource while a writer with flushed pages is rolled back, or readers of a sibling resource while the database is swept |
| On main | Yes: four of four variants failed |
| Smallest repair | `removeAndGet(key)`, then `retire()`, as for the HOT caches. `MC_cache_sweep_repaired` finds no error; with patched classes all four variants pass |

## Seen on the way, not part of the target

- `NodeStorageEngineWriter.closeOrphanedPage` asks the record cache with the logical page key instead of
  the storage key, so its check "is it cached" practically never matches. The retirement respects guards;
  the cost is a reload.
