# Findings: readers against the removal of pages from memory

Five faults, in the order of the harm they do. All are repaired in this branch, and their tests are
regression tests now. Each test failed on the unchanged code, here and on `origin/main` (`266721b0`).

| | Fault | Harm | State |
|---|---|---|---|
| F3 | a HOT leaf is freed under a guard | wrong index answers; a commit can lose index entries for good | repaired |
| F4 | a session closed beside its writer frees pages that the writer still writes | damages the pages of other writers, also of other databases | repaired |
| F2 | a session closed beside its reader takes the guards of others | wrong answers for a reader of another session; pages stay in memory | repaired |
| F1 | a sweep loses a page that is loaded beside it | memory until the process ends | repaired |
| F5 | a sweep of the mini pages leaves old entries | none found in documented use | repaired |

## F3 — A HOT leaf is freed while a reader holds a guard on it

**In plain words.** Two readers use the same index page. The first gives its guard back: the count goes
to zero. Before it looks whether the page has been retired, the second reader takes a guard, and that
succeeds. Now another thread retires the page: eviction, or a writer that takes the page over. The first
reader goes on, sees the mark, remembers "my count was zero" and frees the page. The second reader now
reads the bytes of whatever gets the frame next.

| | |
|---|---|
| Code before | `HOTLeafPage.releaseGuard`: the count was decremented, then the orphan mark read, and the count not looked at again |
| Model | `PageGuards` with `Kind = "hot"`: `MC_hunt_guards_hot_retire` and `MC_hunt_guards_hot_evict` (a retirement only after the count was seen at zero, as the clock does) both violate `NoFreeWhileHeld` |
| Test | [HOTLeafGuardRetireRaceTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/index/hot/page/HOTLeafGuardRetireRaceTest.java): fails after 2 to 907 rounds in five of five runs; the second reader reads `bytes of another index` for `value of the first leaf` |
| Requirement | MEM-104, TXN-201 |
| Wrong answer | Yes, without an error: a guarded read is not validated by a stamp |
| Data loss | Yes, of index entries: with `SLIDING_SNAPSHOT`, the default, `VersioningType.combineHOTLeafPagesForModification` reads the oldest fragment under a guard and carries its entries on. From a freed fragment it carries nothing. Shown once with a pause between the two instructions in a copy of the class |
| Needs | No misuse: two readers of one index page and an eviction or a take-over. The window is a few instructions, so it is rare |
| On main | Yes: the test failed in round 1,641 |
| Repair | The count is read again behind the mark; the side map of a leaf had the same order and the same repair. [Write-up](../../postmortems/hot-leaf-freed-under-a-guard.md). `MC_guards_hot_repaired` finds no error, both hunts still find the fault without the repair |

`KeyValueLeafPage` does the same work under its monitor and has no such window (`MC_guards_record`).

## F4 — A session closed beside its writer frees pages that the writer still writes

**In plain words.** One thread closes a session while another still changes the document through the
session's writer. The close rolls back and gives the memory of all changed pages back. The writer does
not know that and goes on writing into it. By then the memory may belong to somebody else.

| | |
|---|---|
| Code before | `AbstractNodeTrxImpl.close` and `rollback` took `executionLock`. A change took `lock`, and that was null unless the writer commits by itself (`JsonResourceSessionImpl`: by a timer only; `XmlResourceSessionImpl`: by a timer or a number of changes). So the close waited for a running commit but not for a running change |
| Model | `WriterClose`: `MC_hunt_writer_foreign` violates `NoForeignWrite`, `MC_hunt_writer_neighbour` violates `NeighbourStoresItsOwn` |
| Test | [SessionCloseDuringWriteTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringWriteTest.java): a frame that a new owner has cleared is written by the closed writer; close 8 on the classes of main. The control, a writer that has stopped, passes |
| Requirement | TXN-504 (no memory is freed that a worker still reaches), JAPI-104 (closing one session changes nothing for another), TXN-505 |
| Data loss | Yes, in **another** database, whose own writer did nothing wrong. Seven runs found it, three of them on the classes of main, after 774 to 126,282 closes. Twice, both on main, the commit was wrong without an error: `1000134` for `1000130` after 4,513 closes, and the node with `1000104` after 1,163. Three times the committed revision could not be read, and twice a transaction of the other database failed. Read again with nothing else running and the caches emptied, three of three damaged commits were still damaged, so the store on disk is |
| Test for it | [SessionCloseNeighbourDatabaseTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseNeighbourDatabaseTest.java), on demand with `-Dsirix.sessionClose.neighbourSeconds=500`. Its control, closes after the writer stopped, ran 500 seconds without a fault on both versions |
| Also seen | The close itself can fail with a `ConcurrentModificationException`, because the writer changes the log while the close walks over it |
| Harm to its own document | None: the work is discarded, and a commit cannot be torn, because it holds the lock that the close takes (`MC_writer_commit`) |
| Needs | A session shared by two threads and closed while the other still writes, for example a shutdown that closes the session under a running import. JAPI-104 allows sharing the session |
| On main | Yes |
| Repair | Every writer has the lock, and the lock is one word that names the thread: one compare-and-set when a change begins, a release store when it ends. A load takes it once. The close waits for the change in progress, at most for the close timeout, and the writer's next change fails. [Write-up with the counts](../../postmortems/session-close-beside-a-writer.md); requirement TXN-506. `MC_gate` and `MC_gate_live` find no error, `MC_hunt_gate_change` still finds the fault without the lock |

## F2 — Closing a session while one of its readers runs corrupts guards, also those of other sessions

**In plain words.** One thread closes a session while another still moves a cursor of it. Both give back
the same `PageGuard` object. Its `closed` flag is a plain field, so both can pass the test and the count
goes down twice: the second time it takes the guard of an uninvolved reader of another session. That
page can then be freed under a reader that did everything right. In the other direction, the running
reader takes new guards after the close has given back the old ones, and nobody ever returns those.

| | |
|---|---|
| Code before | `PageGuard.close` (test, then set); `AbstractNodeReadOnlyTrx.close` and `NodeStorageEngineReader.close` give the guard back first and mark themselves closed last; `AbstractResourceSession.closeQuiescent` closes readers without waiting for a running read |
| Model | `SessionClose`: `MC_hunt_close_steal` violates `BystanderKeepsItsPage`, `MC_hunt_close_leak` violates `ClosedHoldsNothing` |
| Tests | [SessionCloseDuringReadTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/access/trx/node/SessionCloseDuringReadTest.java). `aSessionClosedDuringAReadHoldsNoPage` fails within the first closes; `aCloseTakesNoGuardOfAReaderOfAnotherSession` after some hundred to some thousand; `aReaderOfAnotherSessionKeepsItsAnswersWhenASessionIsClosed` with `-Dsirix.sessionClose.rounds=80000` after about ten thousand. The control without a running read passes |
| Requirement | JAPI-104 (sharing a session does not change what another transaction sees), JAPI-103, TXN-201, MEM-104 for the lost guard; MEM-108, MEM-201 for the guards that stay |
| Wrong answer | Yes, without an error, for the uninvolved reader: `value 898, parent 1, right sibling 901` became `value -6811813085158.2, parent 902, right sibling -1` |
| Data loss | None seen; the store on disk is not touched by a read |
| Lasting cost | Up to four guards per close stay for the life of the process; their pages can never be evicted |
| Needs | A session shared by two threads and closed while the other reads. The closing thread itself uses the transaction against JAPI-104, but the reader that suffers does not |
| On main | Yes: all three tests failed, the one for the wrong answer after 15,120 closes |
| Repair | A thread takes the guard out of its field with one exchange and gives back what it got; the reader looks at the close latch after it stored a new guard. [Write-up](../../postmortems/session-close-lost-page-guards.md), with what it does not promise. `MC_close` finds no error, three hunts still find a fault without the repair |

The close also failed once in some 100,000 runs with a `NullPointerException`: it tested the guard field
and read it again, and the reader had cleared it in between (`MC_hunt_close_null`). The exchange ends it.

## F1 — The sweep of a resource or database loses the frame of a page loaded beside it

**In plain words.** The sweep looks a page up, retires it and then removes its key. A reader that comes
in between finds the page retired, loads a fresh one and puts it under the same key. The sweep removes
that fresh page from the cache without retiring it. When its reader is done, it is neither in the
cache nor freed.

| | |
|---|---|
| Code before | `BufferManagerImpl.clearCachesForResource` and `clearCachesForDatabase`, for record pages and for fragments. The HOT caches there and `TransactionIntentLog.put` already use `removeAndGet`, with a comment that names this very fault |
| Model | `CacheSweep`: `MC_hunt_cache_sweep` violates `NoLostPage` |
| Test | [ResourceSweepRacingLoadTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/cache/ResourceSweepRacingLoadTest.java): four of four variants fail, each time |
| Requirement | MEM-201; many of them end in the starvation that MEM-108 excludes |
| Wrong answer, data loss | No |
| Lasting cost | One frame (4 to 256 KiB) per hit until the process ends; also the charge of its overflow values until the FIFO reaches them |
| Needs | Readers of the resource while a writer with flushed pages is rolled back, or readers of a sibling resource while the database is swept |
| On main | Yes: four of four variants failed |
| Repair | `removeAndGet(key)`, then `retire()`, as for the HOT caches. [Write-up](../../postmortems/cache-sweep-lost-a-loaded-page.md). `MC_cache_sweep_repaired` finds no error |

## F5 — A sweep of the mini pages leaves entries from before it

**In plain words.** The sweep first raises a counter, so that lookups that began earlier keep nothing.
Then it removes the pages one by one. A lookup that begins between the two sees the new counter, finds the
old page, copies its entries into a new page together with its own, and maps that after the sweep
has removed the old one.

| | |
|---|---|
| Code before | `HOTMiniPageCache.invalidate` and `clear` removed a page outside the lock of its stripe; `discard` did it inside |
| Model | `MiniPages`: `MC_hunt_mini_sweep` violates `NoOldEntry` |
| Test | [HOTMiniPageSweepRaceTest.java](../../../bundles/sirix-core/src/test/java/io/sirix/index/hot/cache/HOTMiniPageSweepRaceTest.java): fails at sweep 1; 4 of 400 recorded traces of the class showed it too |
| Requirement | The promise of the class (`fenceEveryStripe`), which TXN-201 rests on after a truncation |
| Harm | An old entry could be served for a revision number that is given out again. No documented use reaches it: a truncation requires that nobody reads the resource, a rollback discards places in the file that no reader knows, and a removed database's id is not used again |
| On main | Yes |
| Repair | Each page is removed inside `synchronized (stripeFor(key))`; `clear` is a sweep over all pages. `MC_mini` finds no error, `MC_hunt_mini_sweep` still finds the fault without the repair. No lookup that hits pays for it. [Write-up](../../postmortems/mini-page-sweep-kept-old-entries.md) |

## Seen on the way, not part of the target

- A file copy of a removed database, opened later in the same process, has the id of the removed one. A page
  that a late reader loaded behind the sweep could then be found (`MC_hunt_removal_id` shows that only the
  fresh ids protect). Read, not reproduced.
