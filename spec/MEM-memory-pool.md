# MEM — One evictable memory pool

Spec target: **1.0.0**. Chapter status: **Draft; maintainer decisions of 2026-11-26 folded in**.
Code baseline: `bf3e95c7fbb61c2a054d0af90da3c3f20f6bd64c`
(25 November 2026). [Conventions](CONV-conventions.md) define requirement status, evidence and
conformance. Step 1 (MEM-101 to MEM-109, MEM-401, MEM-402) is implemented and `partial`: its
acceptance tests in [the cache test package](../bundles/sirix-core/src/test/java/io/sirix/cache) are
enabled and pass, and the status stays below `enforced` until a passing default-lane result is
attributed to it (CONV-102). Step 2's MEM-201 and MEM-202 are implemented and `partial` on the same
terms; MEM-203, the step's acceptance, is recorded with one verdict that the maintainer accepted on
2026-12-09; its note says which and why. Step 3
(MEM-301, MEM-302) is implemented and `partial` on the same terms.
[MemSteps](../bundles/sirix-core/src/test/java/io/sirix/cache/MemSteps.java) owns their step
enablement and forced-execution option; test-source presence alone establishes no conformance.

## Scope

How memory freed in one place becomes usable in another without a restart: page frames give their
budget back on demand across size classes (step 1), the buffer-manager caches share one frame
budget with proportional eviction (step 2), and the compact-image pool is charged as a reservation of
that budget (step 3). The design follows Umbra (one pool, `MADV_DONTNEED` on eviction), vmcache
(batched release, optimistic readers detect release by version), LeanStore (one replacement policy
over the whole pool) and CedarDB (one budget), adapted so that same-class reuse keeps its current
zero-syscall path. Decisions Q1–Q5 of 2026-11-25 are binding here, except that the optional per-cache
caps of Q3 are gone since the maintainer's direction of 2026-12-09 (MEM-201).

**Terms.** *B*: the effective allocator budget (`sirix.allocator.maxSize` / persisted
`maxSegmentAllocationSize`, clamped by `MemorySegmentAllocator.clampToPhysicalHeadroom`).
*L_f*: the frame commit limit, `B − B/8 − oversizedHeadroom` (today's `frameCommitLimit`). A frame
slot of class *c* is in exactly one state: **fresh** (never minted), **owned** (handed out),
**recycled** (released by its owner, resident, charged), **in transfer** (claimed by a release
batch) or **returned** (its memory given back to the OS, uncharged). *Granule*: the larger of the
slot size and the OS page size *P* read from the platform at initialization (never assumed 4 KiB:
macOS arm64 uses 16 KiB, some Linux arm64 kernels 64 KiB). *Shortfall*: a **byte shortfall** of
`charged − (L − s)` when the budget refuses a request of *s* bytes at limit *L*, or a **slot
shortfall** of one slot of class *c* when the budget admits the bytes but *c* has no free slot.
*Batch*: 2 MiB, or one granule when a granule is larger.

## Requirements — step 1: frames return budget across classes

### MEM-101 — Accounting identity

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [FrameSlotAllocator.java](../bundles/sirix-core/src/main/java/io/sirix/cache/FrameSlotAllocator.java) `commitFreshSlot`, `releaseSlot`, `shutdown`
- **Verified by:** `FrameBudgetAccountingTest` (deterministic, recording `VirtualMemory` fake): after every operation of a seeded sequence of allocate/release/transfer/re-charge/shutdown over all seven classes, assert both identities and the limit; jqwik property `FrameBudgetAccountingProperty` with the same oracle.
- **Evidence class:** doc-only
- **Gap/note:** —

For every class *c*: `minted(c) = owned(c) + recycled(c) + inTransfer(c) + returned(c)` and
`chargedFrames(c) = slotSize(c) · (owned(c) + recycled(c) + inTransfer(c))`. Process-wide,
`committedBytes = Σ chargedFrames(c) + non-frame charges` (scratch, slabs, oversized, aggregation).
At every linearization point the non-execution charge MUST NOT exceed the limit that admitted it,
and frame charges MUST NOT exceed *L_f*. Bytes MUST be refunded only after the OS release of those
bytes returned success (MEM-104), and MUST be re-charged before a returned slot is handed out
(MEM-105). After `shutdown()` `committedBytes` MUST be 0.

### MEM-102 — Same-class reuse and the read path are unchanged

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `acquireSlot`, `popRecycledSlot`, `releaseSlot`, `acquireVersion`, `validateVersion`
- **Verified by:** `FrameReuseSyscallFreeTest`: a warmed allocate/release cycle within one class, and a cycle that refills from the class's own recycled set, issue zero `VirtualMemory` calls (recording fake). `FrameReuseAllocationBudgetTest`: cycle allocation is bounded by the returned handles and an independent JDK segment control; `readStamp`/`validateStamp` allocate exactly zero under CONV-306's drained top-tier lane. The suite documents its fixture and handle allowance. The CONV-302 comparison of step 1.
- **Evidence class:** doc-only
- **Gap/note:** —

Allocating from a class's recycled set and releasing into it MUST NOT issue an OS call, take a lock,
allocate, or add a shared-memory write beyond today's. An optimistic read (stamp acquire and
validate) MUST execute the same operations as today. Transfers run only after a reservation was
refused; the re-charge check of MEM-105 runs only where a fresh slot is minted today.

### MEM-103 — Cross-class transfer on demand

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `reserveCommittedBytesUpTo`, `acquireSlotOrWait`, `reserveScratchCommittedBytes`
- **Verified by:** `CrossClassTransferTest` (independent allocators, *B* = 256 MiB, default reserves, 4 KiB OS-page fake): (a) fill the 64 KiB class to *L_f* = 208 MiB, release every slot, allocate one 4 KiB frame — throws `OutOfMemoryError` on the baseline and succeeds on the change without firing the pressure listener (counting listener) and without parking; (b) scratch: hold 208 MiB of frames plus 16 MiB of live scratch, exhausting its 224 MiB ceiling; slabs: independently hold 208 MiB of frames plus 12 MiB of live slabs, exhausting their 220 MiB ceiling. In each case the next 4 KiB reservation is refused while the frames are owned; release the frames, retain the live non-frame charges, then retry: mandatory scratch throws and slab allocation is refused on the baseline, while both succeed on the change without pressure or parking. (c) Batch bounds: with byte shortfalls of 1 byte, one granule, and one batch + 1, the refunded bytes are ≥ the shortfall and ≤ shortfall + one batch; (d) no recycled slot of the requesting frame's own class is returned while that class's recycled set is non-empty; (e) with recycled bytes in three other classes, slots are taken from the class holding the most recycled bytes first, re-ranked after each batch. `ClassSlotReliefTest`: exhaust class *c* with budget left through a bounded-capacity fake, leave unguarded class-*c* frames cached alongside other classes, and assert that a request for *c* succeeds by recycling one class-*c* slot without evicting other classes, transferring bytes or parking.
- **Evidence class:** doc-only
- **Gap/note:** Batch and source order decided 2026-11-26 (2 MiB, most recycled bytes first).
  `FrameSlotAllocatorSearchProgressTest` bounds cumulative scan work and checks wraparound;
  it also covers sparse words, partially minted granules and wraparound in a partial final word.
  `HOTLeafPageFrameClassTest` checks backing-frame classification through promotion, eviction and close.
  `FrameSlotAllocatorFrameTransferTest` checks actual HOT slot relief for class 0, slot 0.
  `KeyValueLeafPageSecondaryFrameReliefTest` checks actual eviction for sidecar chunks and column
  allocations, including final-owner, retained-replacement and deferred-materialization transitions.

When a reservation has a byte shortfall, the allocator MUST, before firing the pressure listener,
claim recycled slots up to the shortfall and give them back (MEM-104). A frame request claims slots
of other classes; a non-frame request may claim any class. Classes MUST be drained in descending
order of recycled bytes, re-ranked after each batch. The refund MUST be at least the
shortfall when that many granule-releasable recycled bytes exist, and MUST NOT exceed the shortfall
by more than one batch. Claiming MUST use the same compare-and-set on the recycled bit set and the
same `recycledCount` credit as allocators, so a slot is never both claimed and allocated. After the
pressure listener runs, and on every round of the existing wait loop, the transfer MUST be retried
before parking. In a quiescent class, draining and re-charging N slots MUST take O(N + W)
bit-set word probes in total, where W is the number of minted words; repeated requests MUST NOT
rescan cleared prefixes. Searches MUST wrap to discover slots returned or recycled behind their
previous position. Transfers MAY be serialized among themselves (for example by a try-acquire flag);
a request that finds a transfer in progress MUST fall through to the existing wait loop and MUST
NOT block an allocate or release fast path.

When pressure is needed, `acquireSlotOrWait` MUST pass the requesting class, shortfall kind and
amount to the pressure listener. For a slot shortfall, the listener MUST evict unguarded entries
holding frames of that class until one slot is recycled, preserving the existing tier order
restricted to that class. It MUST NOT evict entries that cannot recycle a frame of that class or
transfer other classes' budget for slot relief. An eligible entry MAY also release secondary frames
of other classes. A zero-copy page holding a payload slice MUST classify the backing frame, including
its serialized header, rather than the payload weight. Record-page classification MUST include all
owned sidecar chunks and allocator-backed column allocations, including replaced allocations retained
until table close. Shared column allocations qualify only when the page is their final owner;
heap weight, external payloads and unmaterialized deferred wire bytes do not imply frame ownership.
This applies in step 1 as well as under MEM-202 in step 2; each retry MUST distinguish byte pressure
from slot pressure anew.

### MEM-104 — Release protocol and reader safety

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** new transfer path in `FrameSlotAllocator`; [VirtualMemory.java](../bundles/sirix-core/src/main/java/io/sirix/cache/VirtualMemory.java)
- **Verified by:** `HOTLeafGuardRetireRaceTest`: a second guard and a retirement fall into the release of the first guard. `FrameReleaseProtocolTest` (fake): call order per batch is claim → all versions odd → one OS call per contiguous granule-aligned run → versions even → refund; each version is strictly greater after the transfer; a run never covers an unclaimed slot. `GranuleAlignmentTest`: with *P* = 16 KiB and 64 KiB (fake), a 4 KiB slot is returned only when all slots of its page are claimed, otherwise it goes back to the recycled set charged. *Existing, rerun:* `HOTLeafUseAfterCloseTest`, the poison-on-release suites and `HOTStructuralPropertyTest` (eviction + poisoning) with a test-only switch that returns every slot to the OS on every release (the worst case); `OptimisticReaderReleaseStressTest`: readers spin `readStamp`/read/`validateStamp` on slots being released, re-charged and reissued on real memory; no fault, no validated read of bytes other than the owner's. `RecordPageGuardOwnershipTest` (`aPathSummaryPageOfAWriterIsNoReadersPage`, `aWriterLeavesThePathSummaryPagesOfReadersAlone`, `aPathIsThereWhileAWriterLoadsItsPage`): the last paragraph.
- **Evidence class:** doc-only
- **Gap/note:** vmcache §3 is the precedent: a reader of a released page reads zeros and its version check fails.

A frame MUST NOT be given back while a reader holds a guard on its page. For a retired page, "no guard"
MUST be decided by a count read after the retirement mark, because only then can no new guard succeed.
Only recycled slots (no owner, no guard) MAY be returned. For each claimed slot the version MUST go
to odd before the OS call and to the next even value after it, and MUST never decrease. An optimistic
read overlapping any part of that window MUST fail validation. An OS call MUST cover only whole OS
pages that lie entirely inside claimed slots; slots that cannot form such a page MUST go back to the
recycled set, still charged. The slot's address MUST stay readable and writable for the allocator's
lifetime: slot memory MUST NOT be unmapped, decommitted (`MEM_DECOMMIT`) or offered
(`OfferVirtualMemory`) while the allocator lives. Readers MUST NOT rely on released contents being
zero or being stale; both occur.

A page in memory that the reference of a stored record page names MUST be one that a page cache has
admitted. A page that a transaction has loaded for itself, as a write transaction does with the pages
of the path summary, MUST NOT be named there, and such a transaction MUST NOT read or retire the page
that is. So no transaction takes away a page that another one is loading or reading, and no read
answers that a stored record does not exist because its page went at that moment.

### MEM-105 — Re-charge before minting

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `commitFreshSlot`, `popFreshSlot`
- **Verified by:** `FrameRechargeTest` (fake): with returned slots in class *c* and none recycled, the next allocation of *c* reserves the bytes, takes a returned slot and leaves `nextFreshIndex` unchanged; with the reservation refused it claims nothing and the returned count is unchanged; a re-charged slot is handed out with the normal odd/even version transition.
- **Evidence class:** doc-only
- **Gap/note:** —

A request that finds its class's recycled set empty MUST take a returned slot of that class before
minting a fresh index. It MUST reserve the bytes first (same limit as a fresh slot) and claim the
slot only after the reservation succeeded; a refused reservation MUST leave the returned set
untouched. A re-charged slot's contents are unspecified; the dirty-reuse contract applies.

### MEM-106 — Platform release primitives

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [PosixVirtualMemory.java](../bundles/sirix-core/src/main/java/io/sirix/cache/PosixVirtualMemory.java), [WindowsVirtualMemory.java](../bundles/sirix-core/src/main/java/io/sirix/cache/WindowsVirtualMemory.java)
- **Verified by:** `PlatformReleaseSemanticsTest`, run on every CI lane (Linux x64, Linux arm64, macOS arm64, Windows) on a real reserved region: write a pattern to every page of a granule-aligned run and record residency, release the run, then (1) immediately measure residency before any read or write of that run: on Linux and macOS it drops by at least the run size (Linux `mincore` or `/proc/self/smaps_rollup`; macOS `proc_pid_rusage` `ri_phys_footprint`); on Windows the working set (`GetProcessMemoryInfo`) is recorded in the test output, not asserted; (2) assert a read does not fault; (3) Linux reads zeros; macOS and Windows read zeros or the old pattern (either accepted); (4) a write after release reads back, also after a second release of a neighbouring run; (5) on a separate released, untouched macOS run, a per-page witness through `mach_vm_page_range_query` shows no page of the populated run reusable before the release, no page still charged after it (each one reusable or reclaimed) and no page reusable after `MADV_FREE_REUSE`; the release lowers `ri_phys_footprint` by the run size, with up to 1/8 of the run allowed short for memory other threads of the process gain meanwhile; the footprint window holds only the release, its calls run once beforehand and every check is deferred past the second sample; and re-charge issues `MADV_FREE_REUSE` and the footprint rises again on first touch.
- **Evidence class:** doc-only
- **Gap/note:** Sources read 2026-11-25. Linux: man-pages `madvise(2)`. macOS: XNU `osfmk/vm/vm_map.c` maps `MADV_DONTNEED` to `vm_map_msync(VM_SYNC_DEACTIVATE)` (deactivate only: pages stay resident, contents kept) and `MADV_FREE_REUSABLE` to `vm_map_reusable_pages`, which returns success without effect when the map page size is below the hardware page size. Windows: Microsoft Learn `VirtualAlloc` (`MEM_RESET`: "does not guarantee … zeros"; "should not be decommitted"; it does not state that pages stay accessible or when RAM is freed), `VirtualFree` (a decommitted page faults), `OfferVirtualMemory` (offered pages are inaccessible). The unused `resetSegment`/`discardToZeros` path, whose macOS `MADV_DONTNEED` did not zero, was removed by #1497; nothing in the allocator relies on `MADV_DONTNEED` zeroing on macOS. Open captain decision: item (1) of the Verified by mapping keeps its exact bound ("it drops by at least the run size") although adjacent `ri_phys_footprint` samples drifted by up to 128 KiB in cold macOS JVMs; it has never failed on the warm `core-non-index` lane, and bounding it with the allowance item (5) now carries would change that stated bound, which is not part of this change ([write-up](../docs/postmortems/2026-12-mem106-macos-footprint-window.md)).

| Platform | Release | Re-charge | Read after release |
|---|---|---|---|
| Linux | `madvise(MADV_DONTNEED)` | none | zero-fill on demand, RAM freed at the call |
| macOS | `madvise(MADV_FREE_REUSABLE)` (MUST NOT use `MADV_DONTNEED`) | `madvise(MADV_FREE_REUSE)` | zeros or old contents |
| Windows | `VirtualAlloc(MEM_RESET)` (decision Q2) | none (pages stay committed) | zeros or old contents; OS commit charge stays at its peak |

The budget refund MUST follow these calls on every platform. On Windows the RAM goes back when the
memory manager needs it, not necessarily at the call; this is accepted and documented, and the
budget identity holds either way. On macOS with a map page smaller than the hardware page
(Rosetta), `MADV_FREE_REUSABLE` succeeds without effect; this is accepted and documented, since
Sirix ships arm64 natively. Native-image builds MUST register any new downcall in both
reachability-metadata files.

### MEM-107 — Error cases

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** transfer path, `acquireSlotOrWait`, `shutdown`
- **Verified by:** `FrameReleaseFailureTest` (fake injecting failures): (a) a failed or throwing release call returns that run's slots to the recycled set, refunds nothing, increments the failure counter, and the transfer continues with other runs; a request whose shortfall is then not covered proceeds to pressure, wait and the existing `OutOfMemoryError`, whose message includes returned and failed counts; (b) a refunded byte taken by another thread before the requester retries: the requester retries in the wait loop and the accounting identity holds; (c) a failing `MADV_FREE_REUSE` does not fail the allocation and is counted; (d) shutdown racing a transfer ends with `committedBytes == 0` and no OS call after the regions were released.
- **Evidence class:** doc-only
- **Gap/note:** —

A release-call failure MUST NOT throw out of the transfer, MUST NOT refund, and MUST leave the slots
recycled and usable. A reservation refused after a successful refund is not an error: the refund
stands and the requester retries. Re-charge advice that fails MUST NOT fail the allocation.
Shutdown MUST close admission to transfers before releasing the regions.

### MEM-108 — No page-frame starvation

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** as MEM-103
- **Verified by:** MEM-103 (a) and `ClassSlotReliefTest`. `FrameStarvationTest`: through a real `BufferManagerImpl` with explicit cache-policy weights allowing *L_f*, fill one class through the record-page cache to *L_f*, then read pages needing every other class; every read succeeds within the existing 10 s wait bound and no `OutOfMemoryError` is thrown while the caches hold unguarded frames covering the byte shortfall. Repeat slot pressure using the bounded-capacity seam of `ClassSlotReliefTest`, with budget left and unguarded frames of the requesting class.
- **Evidence class:** doc-only
- **Gap/note:** Writer intent-log frames stay pinned consumers bounded by the intent-log limit; they are not covered.

A frame request MUST NOT fail while its own class has a recycled slot, or recycled slots of other
classes and unguarded cached frames cover its byte shortfall in releasable granules. For a slot
shortfall, it MUST NOT fail while an unguarded cached frame of its own class can be recycled.

### MEM-109 — Class capacity covers the frame budget

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `FrameSlotAllocator.reserveSizeClasses`, per-class version and scope metadata
- **Verified by:** `ClassCapacityTest` (recording `VirtualMemory` fake): for *B* = 256 MiB, 16 GiB and 64 GiB, every class reserves at least *L_f*, rounded up to whole slots; never-minted capacity has no materialized per-slot version or scope metadata. A refusing fake fails initialization with the class and requested bytes in the error and releases every earlier region. `FrameSlotAllocatorFailureRollbackTest` injects version-materialization and transfer-preparation
  failures and checks admission/mapping rollback. Existing allocator startup tests MUST pass on all four CI lanes with these reservations; filling real 64 KiB frames past 32 GiB is not required, since the fake verifies address-space arithmetic.
- **Evidence class:** doc-only
- **Gap/note:** —

On supported 64-bit platforms, each class *c* MUST reserve at least `ceil(L_f / slotSize(c))`
slots, replacing the current capacity cap. The seven regions reserve a total of 7 × *L_f*, rounded
up per class; this is virtual address space only, not physical commitment. Per-slot version and
scope metadata MUST be materialized only as slots are minted: never-minted capacity MUST cost no
heap beyond fixed per-class tables and the recycled and returned bit sets (one bit each per slot).
Summed over the seven classes, each bit set costs about *L_f* / 16 KiB bytes, about 0.9 MiB at a
16 GiB budget.

Linux `mmap(MAP_NORESERVE)` is not charged under overcommit modes 0/1; mode
`vm.overcommit_memory=2` ignores that flag and may refuse the reservation. macOS anonymous `mmap`
is lazy. Windows `VirtualAlloc(MEM_RESERVE)` charges no commit, only user address space (128 TiB
on x64). A refused reservation MUST fail allocator initialization with an error naming the class
and requested bytes and MUST release all regions already reserved; silently reducing capacity is
forbidden. A failure preparing transfer metadata after reservation MUST release all seven regions.
A failure materializing version metadata MUST leave the fresh index unpublished and refund the
admitted bytes, preserving MEM-101.

## Requirements — step 2: one frame budget in the buffer manager

### MEM-201 — One frame budget, no per-cache caps

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [BufferManagerImpl.java](../bundles/sirix-core/src/main/java/io/sirix/cache/BufferManagerImpl.java) shared-budget constructors, `refuseRemovedCaps` and `FrameCacheCaps`; [Databases.java](../bundles/sirix-core/src/main/java/io/sirix/access/Databases.java) `initializeGlobalBufferManager`; [ShardedPageCache.java](../bundles/sirix-core/src/main/java/io/sirix/cache/ShardedPageCache.java) `evictIfOverBudget`
- **Verified by:** `ResourceSweepRacingLoadTest`: a page loaded while the caches of its resource or database are swept stays cached or is freed by its last reader. `UnifiedFrameBudgetTest` (via the `HeapCacheBudget` and explicit-policy constructor seams): each of the four frame caches alone can hold frames up to *L_f* and reports no maximum; MEM-109 verifies every class's address-space capacity for that promise; `sirix.cache.recordPage` and `sirix.cache.recordPageFragment`, when set to any value, fail initialization with a message that names the property and `sirix.allocator.maxSize`. `MemoryConfigurationTest`: the two properties are no configuration any more. `BufferManagerImplSharedBudgetTest`: the heap-only caches keep their bounds; the test seam caps a cache as an explicit weight does; the verification manager keeps its caps and is no pressure listener; and a manager whose sweepers are started gets one for each capped cache and none for an uncapped one. `ShardedPageCacheClockEvictionTest`: where a cap remains it is a maximum after every put, also when a concurrent put finds an eviction running. `ConfigurationStartupTest`, `HOTHeapCacheBudgetTest` and `CacheSizeMetricsIntegrationTest` cover the test seam's caps and the gauges of a cache without one.
- **Evidence class:** doc-only
- **Gap/note:** Until step 2: record pages 1/2, record fragments 3/16, HOT 1/8 of *B*, summing to 13/16. Between the first step-2 candidate and 2026-12-09 the two properties were optional caps; the maintainer removed them, following LeanStore and Umbra, which run one replacement policy over the whole pool. The heap-only HOT caches are still sized from the former record-page share, half of *B*. A cache without a cap reports a maximum of 0, also through its `_max_bytes` gauge. Open since 2026-12-09: removing the HOT cap left the heap that cached complete leaves retain with no bound of its own. `HOTLeafPage.estimatedRetainedHeapBytes` charges 4 KiB per leaf, 128 B more for a packed body and 144 B per side reference, so the 212,992 leaves a 13 GiB frame budget admits retain roughly 0.8 GiB of heap, and about 1.8 GiB at 32 side references each. Whether that heap gets a bound of its own, heap-derived as the heap-only caches have, is undecided; today the allocator allowance is the only setting over it.

The frame-holding caches (record pages, record fragments, HOT leaves, the native half of the HOT
fragment cache) MUST have no weight cap, default or configured. Their joint frame use MUST be bounded
only by *L_f*, each of them alone MUST be able to hold frames up to *L_f*, and only MEM-202 decides
which of them gives frames back. Every size class MUST have address-space capacity for *L_f* as
required by MEM-109. `sirix.cache.recordPage` and `sirix.cache.recordPageFragment`, the caps of
earlier versions, MUST fail initialization explicitly as removed when set, with a message that names
the property and `sirix.allocator.maxSize`: a cap that is set and silently ignored would let an
operator believe a cache is bounded.

A background clock sweeper reclaims a cache below its cap, so a cache without a cap MUST NOT get
one: the proportional relief of a refused request (MEM-202) is the only reclamation of the frame
caches of a database's buffer manager, and `sirix.clockSweeper.highWaterPercent` does not reach
them. Of the manager `Databases` starts sweepers for, every cache that keeps a cap MUST keep its
sweeper. The verification buffer manager and a manager built through the explicit-weight constructor
are started with none: for them a cap MUST hold where the cache itself enforces it, after every put
and every load.

The heap a cached complete HOT leaf retains beside its frame has no bound of its own in a database's
buffer manager: it is bounded only by *L_f*, through the number of leaves the frame budget admits,
and the relief of MEM-202 neither counts nor frees it except by evicting the leaf. The same holds
for the native half of the HOT fragment cache as far as its entries retain heap.

Three limits remain. None is a cap an operator can put on a frame cache:

- **Heap-only caches** (page, revision root, names, path summary, HOT mini pages, projection blobs,
  compact HOT images, HOT lookups, verdicts, dictionary records) hold no allocator frame, so no frame
  relief can shrink them. They keep their bounds: entry counts and the `HeapCacheBudget` pools. The
  heap-only HOT caches stay sized from a quarter of *B*/2.
- **The verification buffer manager** of a backup check (`BufferManagerImpl.forVerification`) is
  private to one check and is not the allocator's pressure listener, so the pool cannot ask it for
  frames. Its record-page and record-fragment caches keep fixed caps of 1 MiB each; its HOT frame
  caps derive from that record-page weight in `BufferManagerImpl.forVerification`.
- **Test seams.** The allocator budget of a process is fixed by its first initialization, so a test
  that needs eviction in a shared process cannot shrink the pool. The explicit-weight constructor of
  `BufferManagerImpl` and `Databases.reinitializeBufferManagerForTesting` MAY cap a frame cache for
  that; they are test seams and MUST NOT be reachable from configuration.

### MEM-202 — Proportional eviction up to the shortfall

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `FrameSlotAllocator.PressureListener`, [BufferManagerImpl.java](../bundles/sirix-core/src/main/java/io/sirix/cache/BufferManagerImpl.java) `relievePressure`, [ShardedPageCache.java](../bundles/sirix-core/src/main/java/io/sirix/cache/ShardedPageCache.java) `evictBytesUnderPressure`, [KeyValueLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/page/KeyValueLeafPage.java) region builders, [HOTLeafPage.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/page/HOTLeafPage.java) slot growth, [HOTFragmentCache.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/cache/HOTFragmentCache.java)
- **Verified by:** `PriorityEvictionTest`: with all four frame caches populated and a byte shortfall of one frame, each cache gives its share of one batch (within one entry); a cache with fewer unguarded frames than its share gives them all and the others give the rest in proportion to what they hold (within one entry); a small cache in use beside a large cold one loses only its share over a sequence of shortfalls several times its size; a cache whose share of one call is below one entry gives an entry every so many calls; one dominant cache beside three small comparable ones stays within two entries of its share after every call of a long sequence, and passes one entry at some of them; a cache that was guarded through several calls gives only its share of the later ones once its guards are released; caches equally far behind give in the stated order; a carried remainder stays the same bytes when the caches change size between calls; freed frame bytes are ≥ the byte shortfall and ≤ byte shortfall + one batch. With class *c* exhausted and budget left (bounded-capacity fake), only class-*c* frames are eligible, in the order record pages, HOT leaves, fragments; eviction stops once one slot of *c* is recycled and other classes retain their frames. A guarded entry is never evicted; a cache under its cap is not shed by 25%. `BufferManagerImplPressureTest`: byte relief leaves the heap-only caches alone, what one fragment cache cannot give the other gives, and a shortfall beyond every unguarded frame evicts them all. `ShardedPageCacheFrameBytesTest`: the frame bytes a cache reports exclude the heap its HOT leaves retain and follow every way a page enters, is replaced in and leaves the cache. `ChunkedPageFrameBytesTest`: of a lazily loaded record page that still holds encoded chunks, the cache's frame bytes are the page's allocator frame alone, and byte relief reports exactly that. `ReliefUnderRegionTableMonitorTest`: byte relief, slot relief and both admissions complete while another owner of a cached record page's region table holds that table's monitor, and what byte relief reports is the drop of the cache's frame bytes. `ReliefUnderPageMonitorTest`: with a second thread holding a cached record page's monitor, byte relief, slot relief and a displacing put each detach the page — mapping and charge — while the close still waits, a relieving thread is served meanwhile, and once the monitor is free the page is closed and its frames are back with the allocator. `RegionInstallEvictionGuardTest`: a real allocator refusal during number, double, string, names and boolean derivation, the number ensure entry point, and HOT slot growth cannot evict the installing page; the page stays cached, completes its install, releases its guards and leaves no live frame behind. `ReliefUnderPageMonitorTest` also checks private-candidate and racing-winner guard acquisition against relief of a colliding map entry. `ClockSweeperBudgetGateTest`: physical close waits for a page monitor without holding the eviction lock. `DetachedPageOrphanHandoffTest`: with a detached page's deferred retirement parked at its entry, the page relief detached and the page a displacing put detached are each already orphaned when `removePage` reports no mapping for them, and a page `removePage` takes out of a live mapping is handed over neither orphaned nor closed and stays guardable. `ShardedPageCacheTest`: a clear has detached, uncharged and orphan-marked every entry before the first page's frame is released, and leaves a guarded one to its holder; a removal whose key forget fails still drops the mapping and the charge and hands the page over neither orphaned nor closed. `ShardedPageCacheClockEvictionTest`: concurrent budget evictions detach and remove both excess charges before either physical close finishes. `CacheChargeLedgerTest`: the non-frame bytes a cache subtracts are the sum over its recorded charges after every change of them. `ShardedPageCacheClockEvictionTest`: the clock hand continues where the previous relief stopped and wraps, a recently used page gets one second chance, and pages kept hot cannot starve the request (MEM-108). `ShardedPageCacheLoadReliefTest`: relief requested by a page load evicts from the cache that is loading and keeps the loaded page, and relief by another thread does not wait for a running load. `PressureReliefAllocationBudgetTest`: inside a clock revolution that has already started, relief allocates nothing per evicted entry; the start of a revolution allocates one key iterator over the cache (CONV-306). *Existing:* all work-budget tests (`docs/VERIFICATION.md` *Work budgets* block).
- **Evidence class:** doc-only
- **Gap/note:** Replaced the blanket shed of a quarter of every cache. Byte relief no longer clears the heap-only caches: they hold no frame, and relief is routine once the frame caches share one budget. Because a load's own refused allocation is relieved on the loading thread, a cache loads a page under a per-key lock outside its map ([write-up](../docs/postmortems/cache-load-relief-reentrancy.md)). Until 2026-12-08 byte relief had a strict priority (combined record pages, then HOT leaves, then fragments; decision Q3 A). The MEM-203 comparison showed it emptying the small HOT-leaf cache a load was using before a large cold fragment cache gave one entry ([write-up](../docs/postmortems/2026-12-08-strict-eviction-priority.md)); the maintainer replaced it with the proportional rule on that day. Advancing each clock by a scan budget instead of an eviction share, so that a cache in use gives less than its share, stays open as a refinement of the rule's first sentence; it would replace the "within two entries of its share" clause, which states the 1.0 form. Slot relief keeps its order: the comparison's loads saw no slot shortfall, so nothing was measured against it. The bound is two entries because the giver is the cache furthest behind its share: when a small cache gives a whole entry, the largest cache is credited almost all of that entry on top of the positive balance it already had, and a dominant cache works that balance off by only a fraction of an entry per entry it gives. Where only two caches hold frames the balances are mirror images and a cache gives only while it is the one behind, so a single gift moves it by less than an entry and it never leaves one entry of its share. The bound is per relieving thread: threads that are refused at the same time read the carried remainders independently and may each pick the same giver, so at an instant a cache can be as many as the concurrent relievers minus one entries further off its share. The remainders stay sum-zero, so the following rounds give it back, and relief is deliberately not serialised — a lock there would sit on the refusal path of every reader. Each round truncates a cache's credit to whole bytes, so a long enough sequence drifts past two entries: over the 212,992 rounds that evict a 13 GiB frame budget once, one per entry, the giver of an unequal split gives up to about three entries more than its exact share and the others that much less, a relative deviation of about 1.5e-4 (holdings whose share divides an entry exactly, as equal ones do, truncate nothing). Carrying the fraction instead of dropping it would change the rule, so it is not done. A region table that two cached pages retain counts its allocator frames in both of their caches: the single-fragment combine hands the combined record page the fragment's own table, and the fragment stays in the record-fragment cache while the combined page is in the record-page cache, so each of the two reports those frames as its own. While the table is shared, a relief call can therefore report up to that many bytes more than it freed, because evicting one holder only drops its reference and releases nothing. The allocator asks again while the pool still has no room, so the effect is a later relief and never a wrong result. Single ownership of a shared table's frames — charging them to one holder, or defining shared ownership in the metric — is an open point (2026-12-10). A cache charges an entry's frames when it admits it. Frames a cached record page takes afterwards — the number or string region a query builds on its first use of a combined page — are not added to the charge until the entry is replaced or evicted, so the cache's share can be understated by them. Relief then asks that cache for too little, the allocator refuses again and relief runs again, so the effect is a further relief call and never a wrong result. Charging a region installed after admission to the owning cache is an open point (2026-12-10). The close-side lock cycle is addressed at both boundaries (2026-12-10). Under the eviction lock and inside compute functions, the cache detaches entries, uncharges them and marks them orphaned; the physical close runs after those locks are released, before relief returns. The mark goes out with the detachment because the close no longer does: between the two the entry is unmapped, and only the mark tells a thread taking that page private that the cache is still about to close it ([write-up](../docs/postmortems/detached-page-orphan-handoff.md)). A last-owner close may take both the page monitor and the region-table monitor, so neither is acquired under those cache locks. Region builders guard the install before taking the page monitor and release the guard after leaving it; HOT slot-memory growth does the same. Slow guarded admissions acquire guards outside compute and retry publication when the observed mapping changes, so guard acquisition cannot hold a bin lock while waiting for an allocating thread's page monitor. The slot-relief and sweeper teardown hazard predates this change ([write-up](../docs/postmortems/cache-load-relief-reentrancy.md)).

The pressure listener MUST receive the shortfall kind, byte amount or slot count, and requesting
class for frame requests, and MUST evict only unguarded entries. It runs on whatever thread the
allocator refused, so relief MUST NOT wait for a lock that a thread requesting a frame can hold. A
region table is allocated from under its own monitor, so neither relief nor admission may read what
a cached page holds under that monitor: both MUST complete while another owner of a cached page's
region table holds it. A page's own monitor is such a lock as well, because a region is derived and
its payload allocated under it. Under a cache's eviction lock and inside its map-compute functions,
relief and admission MUST therefore do no more than detach an entry — its mapping, its charge and
the orphan mark below — and MUST leave the physical close of the detached page to after both are
released: that close takes the page's monitor, and the monitor of its region table when the page is
the table's last owner. A detached page MUST be marked orphaned before the cache releases the lock
that serialized its detachment, and marking MUST take no monitor. Otherwise the page is, for the
length of the deferred close, unmapped and not yet dead, and a thread taking a cached page private —
a copy-on-write asking the cache for exactly that page — cannot tell a transfer of ownership from a
page the cache is still about to close, so it keeps one whose frames that close then frees
underneath it. A
relief call MUST retire every detached page before it returns; absent a racing guard or another
owner of a shared table, the released frames are then available when the refused request retries. A thread that asks the allocator while holding a page's
monitor MUST hold a guard on that page, so for that window the page is no eviction candidate and no
region is installed into a closed page.

For a byte shortfall, all classes are eligible and no frame cache has priority over another: the
clock of each frame cache (record pages, HOT leaves, record fragments, native HOT fragments) MUST
advance in proportion to the frame bytes that cache holds. The frame bytes of a cache are the
allocator frames its entries hold, and the bytes a relief call reports as freed are the frame bytes
charged for the entries it evicted: the figure recorded when each was admitted, which is the amount
by which the cache's frame bytes drop. Two parts of an entry MUST NOT count towards them. The first is the Java
heap it retains: a HOT leaf's estimate, and of a record page the chunks it has not expanded yet and
the deferred region payloads it still holds as byte arrays. The second is native memory it holds
that is no allocator frame: the payload bytes a region table took from an arena of its own. What a
region table and an overflow-slot sidecar take from the allocator are frames and MUST count. Both
excluded parts stay in the cache weight, which only the caps that MEM-201 leaves look at. A
database's buffer manager keeps none of those caps on a frame cache, so the heap of its leaves is
bounded only by the frame budget, through the leaves it admits (MEM-201).
In 1.0 the proportion holds for the bytes evicted: each cache's evicted frame bytes MUST stay within
two entries of its proportional share of the bytes evicted, within one relief call and over a
sequence of them; where only two caches hold frames, within one entry of it. A remainder is carried
per cache for that, so a cache whose share of one call is below one entry gives an entry every so
many calls instead of one per call. What a cache cannot give because the rest of it is guarded MUST
be given by the other caches in proportion to the frame bytes they hold, and MUST NOT remain a debt
of that cache. Where caches are equally far behind their share, as
all are before the first relief, they MUST give in the order record fragments, native HOT fragments,
combined record pages, HOT leaves: a fragment is the input that a cached combined page or HOT leaf no
longer needs. That order decides single entries and is no priority. Within a cache, its clock order
with the second-chance reprieve applies (MEM-108). Eviction MUST stop once freed bytes cover the
shortfall rounded up to one batch.

For a slot shortfall, only frames of the requesting class are eligible and eviction MUST stop once
one slot of that class is recycled; other classes MUST retain their frames. The caches are asked in
the order combined record pages, HOT leaves, fragments, and a later one only when no earlier one
holds an eligible unguarded entry.

Freed frames enter their class's recycled set; MEM-103 moves their budget across classes. FMT-304
holds unchanged.

### MEM-203 — Step-2 acceptance or fallback

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** —
- **Verified by:** CONV-302 comparison (JVM and native image) on SH1, JSONBench and ClickBench subsets.
- **Evidence class:** doc-only
- **Gap/note:** Decision Q3. Two comparisons were run, eight runs each: SH1 queries and load, JSONBench and ClickBench subsets, JVM and native image. The first, on 2026-12-08, ended with one `regression`: the SH1 load on the JVM, median commit time +5.23% against a threshold of 3.44%. Part of it was the strict eviction priority MEM-202 then had, which made the large late commits of the load up to 37% slower; the rule was changed. The second, on 2026-12-09 on the changed candidate, no longer shows that growth (load time +0.28% on the JVM and +0.19% on the native image, both `unchanged`) and again ended with one `regression`, on the same figure: +6.46% against a threshold of 3.69%. Its other seven runs had none; JSONBench on the native image was not judged in either comparison, all its thresholds being above the floor. **2026-12-09, maintainer's decision: this verdict is accepted as explained, and step 2 lands.** The cause: with the frame caches sharing one budget, the apply of a small publication is about 13 ms faster, so its commit starts earlier, and its data-file sync then runs into the sync of the background derived-index maintainer in about 80% of those commits instead of 30 to 50%. A sync that collides takes 7 to 8 ms instead of 1 to 2 ms. The commit's own CPU time is unchanged, apply plus commit of such a publication is 5 ms shorter, and a candidate whose commit was started 14 ms later had the baseline's commit times. The collision is removed in a change of its own ([issue 1568](https://github.com/sirixdb/sirix/issues/1568)). The caps that MEM-201 removed afterwards were unset in the measured candidate, so its defaults are the measured ones.

Step 2 MUST land only with no `regression` verdict under CONV-302 (4% floor) on those suites, or
with every `regression` verdict explained by a recorded cause and accepted by the maintainer in this
requirement's note; an accepted verdict is recorded there with its cause, its evidence and the
change that removes the cause. If it fails, 1.0 ships step 1 with today's fixed shares; no runtime
toggle between the two is required.

### MEM-204 — Stored overflow records have a heap budget

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `StoredOverflowPages`, `NodeStorageEngineReader.readOverflowPage`, `NodeStorageEngineWriter.restoreOverflowRecords`
- **Verified by:** `OverflowHistoryHeapTest`, `OverflowPageSwizzleTest`, `OverflowRecordOwnershipTest`, `StoredOverflowPagesTest`, `LargeValuesOfRowPagesTest` (pages of rows)
- **Evidence class:** code+test (local execution)
- **Gap/note:** The committed fragment cache formerly retained the payload of each overflow record
  read during FSST sampling, independently of the size of the owning frame.

Written document overflow payloads attached to page references MUST share one JVM-wide budget
of one eighth of the maximum Java heap. Admission MUST charge the payload and its bookkeeping
once per retained page, including when several record-page fragments share its reference. A warm
read MUST need only the existing reference lookup. When admission would exceed the budget,
the oldest retained payloads MUST be detached, preserving their durable keys. An oversized payload
MUST remain uncached. Removing or retiring an owning record page or reference, or clearing the
owning resource or database, MUST detach its retained payload and release the charge. Readers
already holding immutable payloads MUST remain safe across detachment. Index overflow reads MUST
remain unpinned. An unwritten overflow record MUST remain available until its write succeeds or
its enclosing transaction is discarded. A spill reference MUST remain resolvable until it is
materialized or discarded. This
holds for all four versioning approaches, XML and JSON, with and without FSST, including abort,
asynchronous flush and a failed commit. The ownership follows the rollback and retry rules of
[TXN-706](TXN-transactions-durability.md#txn-706--a-failing-disk-costs-no-committed-revision) and
the fence and recovery rules of [TXN-705](TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry).

FSST preparation MUST NOT restore already-written overflow records merely to sample or encode
unchanged values. In a clean JVM with a 1 GiB maximum heap, the regression history of 1,100 XML
records, values up to 100,000 characters, INCREMENTAL versioning and an automatic commit every
three changes MUST complete without exhausting the heap. At checkpoints during that history,
after collection and while the transaction and cache are still live, the heap in use MUST remain
below half of the configured maximum heap. This is a workload bound, independent of the frame
budget (MEM-201).

### MEM-205 — A page that no cache admitted is not searched for

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `ShardedPageCache.containsPage`, `ShardedPageCache.membershipWalks`, `CacheablePage.neverCached`, `HOTLeafPage.setLastCacheKey`, `HOTLeafPage.neverCached`
- **Verified by:** `ShardedPageCacheTest` (`aPageThatNoCacheAdmittedIsNotSearchedFor`, `aPageThatWasCachedOnceIsStillSearchedFor`), `HOTTraversalResolutionTest` (`aLeafMadeInTheTransactionIsReleasedWithoutAWalkOfTheCache`), `TemporalAggregateMaintenanceWorkBudgetTest`, `HOTLeafCodecAllocationTest` (the size of a leaf)
- **Evidence class:** code+test (local execution)
- **Gap/note:** A write transaction asks the HOT leaf cache whether it still holds a leaf before it
  releases the frame of that leaf. A leaf that a split made inside the transaction was never cached and
  remembers no key, and the cache was walked from end to end to learn that it is not there. In the
  publication of 200 changed records into temporal aggregates over 20,000 rows that were 16.1 walks of
  37,834 entries each, 38 of the 475 million instructions of one publication; before the aggregate
  parts were stored in leaves of at most 4,128 bytes, 7.0 walks of 21,394 entries, 10 of 447 million.
  No walk ever found its page. 0.6 of the 16.1 walks are for a leaf that was cached once and taken
  out; those remain. An index leaf keeps the record in the field of its remembered key, as the value
  that field has before the first admission: a field of its own made every leaf eight bytes larger.

The page cache MUST answer whether it holds a page instance without visiting the mappings of other
pages when the page records its admissions and no cache has admitted the instance. The answer is
then no. A page that records its admissions MUST record the first one before the mapping that
publishes it becomes visible, and MUST keep that record for as long as the instance lives: removal,
eviction and clearing do not erase it, and a copy of the page is another instance without it.

Every other case MUST get the exact answer, by a walk where one is necessary: an instance that was
admitted once and remembers no key, an instance whose remembered key no longer maps it, and a page
type that records nothing. A wrong no frees a frame that readers still get from the cache
([MEM-104](#mem-104--release-protocol-and-reader-safety)). The cache MUST count the walks that it
makes for this question, so that a test can bound them.

## Requirements — step 3: compact-image pool as a reservation

### MEM-301 — One account for the compact images

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [CompactImagePool.java](../bundles/sirix-core/src/main/java/io/sirix/cache/CompactImagePool.java) `reserveSlab`, `lease`, `decode`, `leaseImage`, `shutdown`; [FrameSlotAllocator.java](../bundles/sirix-core/src/main/java/io/sirix/cache/FrameSlotAllocator.java) `compactImages`, `requireNoLiveOwners`; [HOTFragmentCache.java](../bundles/sirix-core/src/main/java/io/sirix/index/hot/cache/HOTFragmentCache.java) compact half (`retainable`); [PageKind.java](../bundles/sirix-core/src/main/java/io/sirix/page/PageKind.java) `compactImageOwner`
- **Verified by:** `CompactImageAccountTest`: after every lease, release, slab map, fallback decode, eviction and shutdown of a seeded sequence, `pool slab bytes + fallback image bytes + pool metadata bytes ≤ share`, every byte of that account is included in `committedBytes`, and shutdown returns it to 0; at a full account a decode first evicts compact images up to the shortfall and, if the account still refuses, decodes uncached into a scratch lease that the cache does not retain. `CompactImageAllocationBudgetTest` (CONV-306's no-top-tier lane): zero bytes per decode with a warm pool. `CompactImagePoolTest` and `CompactImageOwnershipTest` pin the pool's own contract and the engine's ownership of an image's block. CONV-302 comparison on HOT read suites.
- **Evidence class:** doc-only
- **Gap/note:** RocksDB `CacheReservationManager` precedent: reservations grow in fixed units as the account grows. A slab keeps its size class until shutdown (MEM-302), so a class with no free block and no room to grow evicts one compact image of its own class, then decodes into scratch; re-carving idle slabs for another class is not part of 1.0.

The compact pool, its fallback images and its native metadata MUST be charged to one account that
never exceeds the owner's share (today's heap-derived `HOT_IMAGES` ceiling, now also reserved from
*B*), and the account MUST be reserved from *B* (in slab-sized units, as
it grows) before the bytes are mapped or allocated. A refused reservation MUST make the pool refuse
the lease. A decode the account cannot admit MUST first evict compact images up to the shortfall;
if the account still refuses, it MUST decode uncached into a scratch lease, not into GC-owned
memory outside the account. Lease and release on a warm pool MUST NOT allocate or reserve.

### MEM-302 — Pool slabs are not elastic in 1.0

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** as MEM-301
- **Verified by:** MEM-301 test: idle slabs stay mapped and charged until shutdown.
- **Evidence class:** doc-only
- **Gap/note:** Elastic slabs bring back the occupancy reclaimer that failed four review rounds.

Mapped pool slabs MUST stay reserved until shutdown; MEM-103 MUST NOT take budget from them.

### MEM-303 — Heap bound of cached parent pages

- **Level:** MUST
- **Status:** open
- **Since:** 1.0
- **Code:** [PageCache.java](../bundles/sirix-core/src/main/java/io/sirix/cache/PageCache.java)
- **Verified by:** No existing test mapped. **Planned:** IndirectPageCacheHeapBudgetTest: the retained fragment-list entries of the cache after a series of commits at restore window 32 stay inside the bound; no timing.
- **Evidence class:** doc-only (open question; no behavior is chosen)
- **Gap/note:** Found for issue 1395 and not decided. The page cache is bounded by the number of pages, each counted as one, whatever its references hold. One cached indirect page with 1,024 children at restore window 32 holds 31,744 fragment-list entries of 40 bytes each on the Java heap; an append series at that window ended with `OutOfMemoryError` under a 2 GB heap. The stored form of FMT-228 does not change this: the decoded page is the same object graph. Kept out of the change that introduces FMT-228 so that a timing of the two stored forms differs in the stored form only.

If adopted: the Java heap retained by a cached page that holds child references is counted in
bytes, the fragment lists of its references included, and the page cache stays inside a byte
budget at every restore window, with the entry bound kept as a second limit.

## Configuration and observability

### MEM-401 — Configuration surface

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** [DatabaseConfiguration.java](../bundles/sirix-core/src/main/java/io/sirix/access/DatabaseConfiguration.java) `SEGMENT_ALLOCATION_SIZE_PROPERTY`; `Databases`
- **Verified by:** `MemoryConfigurationTest`: no new public property exists; the removed caps of MEM-201 are refused when set; the reserves keep their values for budgets of 256 MiB, 16 GiB and 64 GiB.
- **Evidence class:** doc-only
- **Gap/note:** Decision Q4.

The one budget setting stays `sirix.allocator.maxSize` / `maxSegmentAllocationSize` (CONF-103; the
first initialization wins). The execution floor (*B*/8), oversized headroom (*B*/16, at most 1 GiB),
scratch reserve and slab-recycle bound MUST keep their current values and properties. The frame
caches have no cap property (MEM-201): `sirix.cache.recordPage` and `sirix.cache.recordPageFragment`
are removed and refused when set. There MUST be no property that restores permanent frames; a
faulty step is reverted instead. The worst-case switch of MEM-104 MUST be a test seam, not a
configuration property.

### MEM-402 — Observability

- **Level:** MUST · **Status:** partial · **Since:** 1.0
- **Code:** `FrameSlotAllocator` stats and `dumpStateForOOM`; `BufferManagerImpl` pressure log
- **Verified by:** assertions inside the MEM-103, MEM-107 and MEM-202 tests on the counters below.
- **Evidence class:** doc-only
- **Gap/note:** —

The allocator MUST expose, per class, the current returned-slot count and monotonic counts of
transfers, slots returned, bytes refunded, bytes re-charged and failed release calls (with the
last error code), and include them in the out-of-memory dump. The pressure log MUST report the
shortfall kind, amount and requesting frame class, and the bytes freed per tier. Counters MUST be
updated only on the refusal path.

## Steps, each landable alone

| Step | Lands | Must prove |
|---|---|---|
| 1 | MEM-101–109, 401, 402 (`FrameSlotAllocator`, `VirtualMemory` backends, class-specific pressure listener) | the planned tests above, including independently exhausted frame/scratch/slab cases in MEM-103, `ClassSlotReliefTest` and `ClassCapacityTest` (capacity arithmetic, lazy metadata, refusal rollback); changed-line mutation testing (CONV-202); the work-budget block; CONV-302 on read suites plus a cross-class workload (JSONBench load then query), JVM and native image, expected parity; `PlatformReleaseSemanticsTest` with residency measured before access and existing allocator startup tests green on all four CI lanes; the native-library smoke runs the MEM-103 (a) sequence in the native image |
| 2 | MEM-201–203 | as step 1, plus MEM-203's suites; by about 2026-12-05 or 1.0 ships without it |
| 3 | MEM-301, 302 | lifecycle and account tests, clean-JVM allocation test, CONV-302 on HOT reads |

Order: 1, then 2, then 3. Step 3 does not depend on step 2.

## Out of scope for 1.0

Dynamic sharing between execution memory and caches (CedarDB's up to 3/4; measured after 1.0, Q4);
elastic pool slabs; returning memory on every eviction (Umbra/vmcache literal); background decay;
epoch-deferred decommit; shrinking the oversized headroom.

## Decisions folded in (2026-11-26)

The maintainer accepted all eight recommendations of the review draft: 2 MiB batch; most recycled
bytes first (MEM-103); Windows RAM returned lazily, accepted (MEM-106); Rosetta no-op accepted
(MEM-106); proportional fragment-tier eviction and HOT caps derived only from a set
`sirix.cache.recordPage` (MEM-201, 202); full compact account evicts then decodes into a scratch
lease (MEM-301); compact share stays the heap-derived `HOT_IMAGES` ceiling, reserved from *B*
(MEM-301); no kill switch (MEM-401). The subsequent capacity review adopted full-*L_f* virtual
capacity per class and class-specific slot relief (MEM-103, 108, 109, 201, 202). One open question
remains: whether item (1) of MEM-106's Verified by mapping keeps its exact footprint bound or
takes the same allowance as item (5); see that requirement's Gap/note.

On 2026-12-09 the maintainer removed the optional caps of that review ("HOT caps derived only from a
set `sirix.cache.recordPage`"): the frame caches have no cap at all, as LeanStore and Umbra run one
replacement policy over the whole pool (MEM-201, MEM-401).
