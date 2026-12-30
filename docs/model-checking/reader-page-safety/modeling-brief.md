# Readers against the removal of pages from memory: modelling brief

Phase 1 (code analysis) of a [Specular](https://github.com/specula-org/specula) run, carried out by
hand with its phase guides and TLA+ tools. Results: [bug-report.md](bug-report.md). How to run:
[README.md](README.md).

## 1. System overview

Category B: one process, shared memory, locks and atomics. Pages live in frames of
`FrameSlotAllocator`. The caches (`ShardedPageCache`) map a storage key to a page; a mapping changes
only inside `ConcurrentHashMap.compute`. A reader either guards a page (a count) or reads it without
a guard and then proves the read with a stamp. Removal is: unmap, orphan mark, close when the count is
zero; the last guard closes otherwise.

## 2. Scenarios

| # | Model | Mechanism | Evidence in the code | Priority |
|---|---|---|---|---|
| 1 | `PageGuards` | acquire, release, orphan mark and close of one page race; the frame is given back once and never under a guard | `KeyValueLeafPage`: `acquireGuard`, `releaseGuard`, `markOrphaned`, `close` (monitor); `HOTLeafPage`: the same names, lock-free | high |
| 2 | `StampRead` | a read without a guard runs beside close, release, transfer and reuse of its frame; the stamp must refuse it | `HOTLeafPage.readStamp`, `validateStamp`, `releaseMemory`; `FrameSlotAllocator.releaseSlot`, `releaseBatch` | high |
| 3 | `FrameSlots` | recycled bit, credit, budget, transfer between classes, waiting request, shutdown | `FrameSlotAllocator`: `popRecycledSlot`, `pushRecycledSlot`, `transferFrameBudget`, `acquireSlotOrWait`, `shutdown` | high |
| 4 | `CacheSweep` | load, eviction, take-over by a writer, `clear` and the sweep of a resource meet on one key | `ShardedPageCache`: `getOrLoadAndGuard`, `evictAtClockHand`, `clear`, `remove`, `removeAndGet`; `BufferManagerImpl`: `clearCachesForResource`, `clearCachesForDatabase` | high |
| 5 | `FragmentCombine` | two readers combine a page from its fragments while a fragment is evicted; loads may fail | `NodeStorageEngineReader`: `getPageFragments`, `getPreviousPageFragments`, `adoptFragmentBatch` | high |
| 6 | `OverflowBudget` | two readers load one overflow value, the owner retires, the resource is cleared | `StoredOverflowPages`: `retain`, `release`, `clear`; `KeyValueLeafPage.ownsReference` | medium |
| 7 | `SessionClose` | one thread closes a session while another moves its cursor; a reader of another session stands on the same page | `PageGuard.close`; `AbstractNodeReadOnlyTrx`: `close`, `releaseCurrentPageGuard`; `NodeStorageEngineReader.close`; `AbstractResourceSession.closeQuiescent` | high |

## 3. Recommendations

**Granularity.** One action is one atomic access, one monitor section or one `compute` of the code.
In `CacheSweep`, `FragmentCombine` and `OverflowBudget` guard and close are one action, because
`PageGuards` checks their inside.

**Not modelled.** Bytes of pages beyond "which page do they belong to"; queries; writers other than
the take-over of a page and the wait for a frame; commit and recovery (another session's target); the
hardware memory model: TLC explores sequentially consistent interleavings, so the fences of the
stamps are an assumption here.

| Fault | Models | Bound |
|---|---|---|
| a fragment read or its adoption fails | `FragmentCombine` | `MaxFaults` |
| the operating system refuses to take memory back (MEM-107) | `FrameSlots` | `MaxOsFaults` |
| the releaser of a frame fails after the tombstone | `StampRead` | `ReleaserMayFail` |

**Fairness.** Weak fairness per thread and only for steps of an operation that has begun and for a
reader giving a guard back. Load locks, monitors and `compute` are blocking Java locks whose holders
run on; `acquireSlotOrWait` parks for a bounded time and tries again. Faults are never fair.

## 4. Properties and the requirements they state

| Property | Model | Kind | States |
|---|---|---|---|
| `NoFreeWhileHeld` | PageGuards | safety | MEM-104, TXN-201: a frame is not given back while a reader holds the page |
| `FreedOnce`, `RetiredIsFreed`, `CountExact` | PageGuards | safety | MEM-101, MEM-201: given back exactly once |
| `EventuallyFreed` | PageGuards | progress | MEM-201: a retired page is freed when its readers go |
| `ValidIsTrue` | StampRead | safety | MEM-104: a read that validates saw its own page |
| `OnePlace`, `WithinLimit`, `CreditExact` | FrameSlots | safety | MEM-101, MEM-103: every slot is in one state, the charge is within the limit |
| `SafeShutdown` | FrameSlots | safety | MEM-107: regions go back only when nobody owns, admits or transfers |
| `Progress` | FrameSlots | progress | MEM-108: a waiting request ends when guards drop |
| `GuardedIsOpen` | CacheSweep | safety | TXN-201, MEM-104 |
| `NoLostPage`, `NoLostPageAtRest`, `ChargeExact` | CacheSweep | safety | MEM-201: an open page has an owner; the budget counts mapped pages |
| `ReadersReturn` | CacheSweep | progress | MEM-108: no reader waits forever for a load lock |
| `CombinedIsWhole`, `FragmentsStayOpen` | FragmentCombine | safety | VER-301, VER-305, TXN-201 |
| `AllGivenBack` | FragmentCombine | safety | MEM-201, also after a failure |
| `BothEnd` | FragmentCombine | progress | no reader waits forever |
| `WithinBudget`, `ChargedOnce`, `SwizzledIsCharged`, `RetiredReleases`, `RightPayload` | OverflowBudget | safety | MEM-204 |
| `BystanderKeepsItsPage` | SessionClose | safety | JAPI-104, TXN-201, MEM-104 |
| `ClosedHoldsNothing` | SessionClose | safety | JAPI-103, MEM-108, MEM-201 |
