# Bug: Unified-pool acceptance oracles

- Fix / issue: Review findings R1–R8 on `fm/sirix-unified-pool-tests`.
- Symptom: The independent MEM tests could reject permitted platform and scratch behavior, accept slab shrinking or allocation regressions, miss OS-release coverage and use-after-unmap calls, or run with ambiguous bindings and a contaminated allocation worker.
- Trigger: Repeated release after writing a new pattern; returning a reusable scratch lease; closing the last lease in several slabs; allocating inside the frame-handle constructor; releasing 4 KiB slots on a 16/64 KiB-page OS; touching the first unmapped region while other regions remain live; enabling the planned allocation suites; supplying incompatible pressure-kind encodings.
- Root cause: R1 is a stale expected-value defect. R2 confuses mapped capacity with outstanding ownership. R3 samples the oracle after the destructive transition. R4 derives an allowance from the measured constructor. R5 fails to establish release eligibility or require an actual return. R6 observes global teardown completion rather than target-region lifetime and lacks an in-flight interleaving. R7 omits the required clean worker. R8 duplicates an unspecified API through discovery alternatives.
- Why tests missed it: Most MEM requirements are planned and their implementation does not exist yet; the acceptance harness itself needed review against the specification.
- Regression tests: `MemTestOracleRegressionTest` exercises the MEM-106 content oracle with successive patterns and foreign bytes, and the MEM-107 recording boundary with a stale target while another region is live. The existing acceptance tests now observe scratch lent-buffer/byte deltas, pre-close mappings (see the [current charge checks](#follow-up-reservation-slack-and-post-recharge-residency)), a fixed 40-byte handle allowance plus an independent JDK slice control, page-sized stress slots with positive return counts before cleanup, and shutdown overlapping a gated release. Both allocation suites use `dictionaryReadViewAllocationTest`. A step's behavior remains conditional on its implementation; the [MEM chapter](../../spec/MEM-memory-pool.md) owns which steps have landed and what their evidence claims, and [MemSteps](../../bundles/sirix-core/src/test/java/io/sirix/cache/MemSteps.java) owns the enablement of their tests. The status sentences below record what was still planned when each round was written.
- Lesson: [Lessons](../LESSONS.md) via [the fragment](../lessons.d/unified-pool-test-oracles.md): establish independent pre-transition observations and explicit witness conditions, and give every seam exactly one contract.

The fixed handle allowance uses an explicitly configured clean-JVM layout: compressed references
and class pointers, ordinary 12-byte headers and 8-byte alignment. The historical handle's payload
is two references, two ints, a long and a close flag; its 37 bytes round to 40. The allowance never
executes that constructor. Extra constructor allocation therefore increases only the measured side.

Before verification, the failing sequences and ordinary callers were traced across repeated and
single platform releases, all lease/decode closes, both allocation controls, stress allocation and
version validation, every recording VM segment operation, pressure production/decoding, and both
constructor seams. Released-region state is checked again after the gated run observer, preventing
the synchronization itself from hiding an unmap that happened while the transfer was paused.

Vision check: these changes protect the specified bytes, reader safety and counted allocation cost;
they add no runtime behavior, persisted setting or default and preserve the independent test contract.


## Follow-up: simulated geometry, shutdown and initial pool capacity

- Fix / issue: Follow-up review R9–R11; the R2 scratch-lease gauges, R3 pre-close retention snapshots
  and R6 per-region lifetime checks were already present and remain intact.
- Symptom: The fake could fail valid simulated-page releases on a host with larger pages; a shutdown
  that spins while draining transfers could deadlock the harness; a pool with prepaid slabs or metadata
  could fail the refused-reservation test despite obeying MEM-301.
- Trigger: Release a 16 KiB run at a 16 KiB offset on a 64 KiB-page host; pause a transfer and wait
  for a spinning shutdown to stop being RUNNABLE; exhaust frame budget then request an available warm
  pool slot while assuming its reservation must fail.
- Root cause: R9 mixed simulated geometry with host primitives. R10 used scheduler state as a
  synchronization contract and rejected the allocator's permitted transient refusal. R11 confused
  construction with an empty account and warm capacity with a new reservation.
- Why tests missed it: Planned allocator and compact-pool APIs are absent from the baseline, and the
  existing oracle regressions did not execute release/recharge simulation or these planned interleavings.
- Regression tests: `MemTestOracleRegressionTest.simulatedPrimitivesPreserveBytesAndHonorInjectedFailures`
  executes the recording invocation boundary for the fixed release/recharge contract with 16/64 KiB
  geometry, patterned real memory, returned and thrown failures, and stale targets. A test-local interface
  supplies those fixed method descriptors while the baseline VirtualMemory interface lacks them; it
  supplies no alternate production binding. `FrameReleaseFailureTest` now bounds its gate and joins,
  always opens the gate after shutdown starts, accepts an overlapping refusal, and retries after the
  transfer finishes. For the current growth-refusal oracle in
  `CompactImageAccountTest.refusedReservationMakesThePoolRefuseTheLease`, see
  [growth attribution below](#follow-up-charged-scratch-mappings-slab-watermarks-growth-attribution-and-resident-recharge).
  These last two acceptance scenarios were still planned when this round was written, and no runtime
  conformance result was claimed for them.
- Lesson: Simulated geometry must have simulated effects; use protocol events rather than scheduler
  states for race coordination; exhaust warm capacity before attributing refusal to a new reservation.

The shared fake has one release/recharge mode: success without touching bytes, or an injected failure.
The unused OS-effect toggle and counter are removed. Real OS effects remain the responsibility of
`PlatformReleaseSemanticsTest` and `OptimisticReaderReleaseStressTest`, which use the real backend.
The existing clean allocation fork and exact reflective contracts are unchanged.


## Follow-up: pre-admission baselines and completed concurrency witnesses

- Fix / issue: R12–R14. The earlier R2, R3, R10 and R11 corrections remain present.
- Symptom: A fallback decode could wrongly retain scratch or evict guarded images before the test
  sampled its baseline; shutdown could be delayed until after the transfer finished; readers could
  reject every recharged version while stable-owner reads kept the stress test green.
- Trigger: Mutate account/cache/eviction state during fallback admission; deschedule the shutdown
  thread before its call; return false for validation of every recharged owner.
- Root cause: These are missing observation boundaries: post-decode values cannot constrain decode,
  a thread-start signal cannot prove shutdown entry, and stable reads cannot witness recharged reads.
- Why tests missed it: Planned acceptance scenarios had assertions on terminal state but lacked the
  prerequisite events that made those assertions relevant to the required execution.
- Regression tests: The fallback test now captures all four account/cache/eviction values before
  each decode and requires equality both immediately on fallback admission and after closing it.
  The shutdown test keeps the transfer gated until `isTerminated()` observes admission closed or
  the overlapping call has actually refused; the wait is bounded and the existing final retry is
  preserved. The reader stress test pauses the first published recharged owner, requires a known
  valid read, and waits for a reader that selected that checkpoint before reading to validate it;
  it also requires a positive churn-read count. The checkpoint is cleared before churn resumes.
- Lesson: Snapshot before the transition being constrained, observe entry inside the operation's
  protocol, and require each reader population to produce successful validated reads.

Pre-verification traces cover fallback admission, normal close and failed assertions (which now
also return the fallback lease); shutdown that waits, spins, refuses or fails to enter; and readers
scheduled before publication, at the paused checkpoint, or after churn resumes. The shutdown witness
uses the existing admission query; no new runtime API, reflective alternative or scheduler-state
requirement is introduced. These scenarios remain planned until the implementation lands; compiling
and selecting them is not evidence of their runtime conformance.


## Follow-up: account ownership and populated recharge runs

- Fix / issue: R15–R16; the earlier scratch-lease, retained-slab, warm-capacity and pre-decode baseline
  corrections (R2, R3, R11 and R12) remain intact.
- Symptom: Frame or scratch charges could conceal an uncharged compact allocation; an untouched
  anonymous macOS run could gain footprint on first write even if re-charge advice did nothing.
- Trigger: Hold all frame budget, let a faulty pool map without reserving, then compare the pool
  account with total commitment. Alternatively release a never-populated macOS run, return success
  without MADV_FREE_REUSE, and write its first pages.
- Root cause: Both observations lacked ownership provenance: global commitment was credited to the
  pool, and first-touch allocation was credited to recharge.
- Why tests missed it: Existing positive totals did not distinguish the source of a charge or the
  cause of a footprint increase.
- Regression tests: `MemTestOracleRegressionTest.unrelatedChargesCannotCoverThePoolAccount` uses
  independently worked byte counts: 64 KiB charged entirely to frames cannot cover a 4 KiB pool;
  72 KiB charged entirely to frames and scratch cannot cover it either; a separate 8 KiB reservation
  covers either 4 KiB or 8 KiB of pool account. Every `assertAccount` caller and both close helpers
  now exclude independently counted frame states and charged scratch backing, including retained
  small buffers, whose mappings stay charged to `committedBytes` (corrected below). Successful
  operations also check the overall budget, frame/pool admission ceiling and non-execution ceiling.
  The macOS test populates runC, observes its release drop without accessing it, observes re-charge
  accounting before any access (restricted below to demonstrably resident backing), and retains the
  first-write footprint assertion. Platform and compact-pool runtime scenarios remain planned.
- Lesson: One owner's charge cannot prove another owner's reservation; populate native pages and
  distinguish advice-time accounting from ordinary first-touch allocation.

The macOS expectation is grounded in XNU's
[resident reusable-page accounting](https://raw.githubusercontent.com/apple-oss-distributions/xnu/main/osfmk/vm/vm_object.c),
`vm_object_reuse_pages`: removing a resident page's reusable state updates pmap reusable accounting.
The immediate post-recharge observation rejects a no-op before subsequent writes can hide it, but
only where the released run's pages are still resident; the restriction is described below. A real
macOS lane is still required; a successful Linux compilation is not evidence of that native behavior.


## Follow-up: charged scratch mappings, slab watermarks, growth attribution and resident recharge

- Fix / issue: Open review findings R2, R3, R11, R12, R15, R17 (`CompactImageAccountTest`) and R16,
  R18 (`PlatformReleaseSemanticsTest`), carried over from rounds 1-5 of the acceptance-suite review.
- Symptom: The pool-account oracles rejected a compliant pool that keeps a returned scratch buffer
  resident, let idle scratch commitment conceal an uncharged pool allocation, accepted a pool that
  shrinks idle slabs at a step no close is adjacent to, accepted decodes that cache scratch memory or
  evict a guarded image, and attributed a refused lease to the budget without showing that only the
  budget denied it. The macOS re-charge oracle required a pre-touch footprint rise even when the
  released run's pages had been reclaimed, where `MADV_FREE_REUSE` cannot restore them.
- Trigger: Close a 128 KiB scratch-backed fallback decode and read the pool's derived commitment;
  hold idle scratch while a pool maps a slab without reserving it; shrink four idle slabs to one
  during a later lease; evict a guarded image to admit a decode; exhaust warm pool capacity, then
  free both the frames and the warm leases before retrying; release a populated macOS run on a
  pressured lane and re-charge it after the system reclaimed its pages.
- Root cause: `FrameScratch` charges `committedBytes` when it maps a region and refunds them only
  when it unmaps one, so `unchargedIdleSmallBytes()` names the recycle-bound exclusion of idle small
  buffers, not an uncharged mapping; subtracting it from the scratch charge moved the pool's derived
  commitment by the size of any returned small buffer in both directions. The remaining oracles
  compared a gauge only against its immediately preceding value, constrained a decode only through
  values sampled after it, or changed two conditions (pool capacity and budget) between the refused
  and the admitted request. The macOS oracle assumed a released run stays resident until re-charge;
  XNU's reuse operation only updates resident reusable pages.
- Why tests missed it: Step-3 behavior does not exist, so no run could reject these oracles; the
  acceptance harness is reviewed against the specification, and the oracle regressions did not cover
  a real scratch borrow/return lifecycle, a slab watermark or the re-charge decision.
- Regression tests: `MemTestOracleRegressionTest.poolAccountIsNotMovedByAReturnedScratchBuffer`
  borrows and returns a 128 KiB `ScratchLease` on a real allocator and requires the pool's derived
  commitment to stay exact while lent, after the return and after the buffer is unmapped; with the
  earlier subtraction it moves by 131072 bytes. `idleSlabsMayNotShrinkBeforeShutdown` and
  `rechargeOracleSeparatesAdviceAccountingFromFirstTouch` execute the two new shared oracles,
  including the no-op re-charge of resident backing and the reclaimed-backing case. The acceptance
  tests now carry a mapped-slab watermark across every step until shutdown and check current
  charge coverage of the whole account after independently subtracting frame and scratch charges,
  constrain each admitted decode through values sampled before it (one new cache entry, its bytes, no
  scratch borrow, no eviction while every entry is guarded), and prove the refused-reservation
  scenario by freeing only the frames and requiring the same lease to be admitted with a grown slab
  while every warm lease is still held; the share is grown until the pool leaves room for one more
  slab unit, which MEM-301's incremental reservation implies. These acceptance scenarios were still
  planned when this round was written.
- Lesson: Read a gauge's definition before subtracting it from a charge; compare a preserved value
  against its watermark rather than its predecessor; change one condition between a refusal and its
  admission; and restrict a platform witness to the state the platform's own code can act on.

A throwaway compliant pool and five deliberately faulty variants of it (idle-slab shrinking, a
mapped slab after a refused reservation, an evicted guarded image, a leaked fallback lease, a cached
fallback decode) were run against the planned suites outside the repository: the compliant pool
passes all nine scenarios, including a variant that prepays a small share whole at construction,
each faulty variant is rejected by the oracle named for it, and the earlier scratch subtraction fails
six of the nine against the compliant pool. Such a fake is never committed, because the seam resolves
the pool by name and its presence would turn planned tests into a false conformance claim.

## Follow-up: reservation slack and post-recharge residency

- Fix / issue: ORACLE-1, ORACLE-2 and ORACLE-3 in the follow-up acceptance oracles.
- Symptom: A compliant pool spending prepaid reservation slack on metadata failed the derived
  slab-charge watermark; a correct macOS recharge could fail after backing was reclaimed between
  the residency sample and the advice, or after unrelated process memory was returned.
- Trigger: Reserve 2 MiB for a 1 MiB slab and 4 KiB metadata, then grow metadata to 8 KiB without
  another reservation; reclaim released pages after a pre-recharge residency sample; return 1 MiB
  of unrelated process memory between otherwise valid footprint samples for a 4 MiB run.
- Root cause: Subtracting metadata and fallback usage from reserved commitment also leaves unused
  whole-unit reservation slack, so that remainder is not a slab-charge invariant. MEM-301 permits
  that slack to fund later metadata growth. The seeded cleanup's exact account/commitment equality
  likewise forbade valid slack. A residency sample before recharge could become stale before the
  advice ran. Exact monotonicity of process-wide footprint incorrectly attributed unrelated memory
  changes to the tested run.
- Why tests missed it: The oracle regressions assumed exact reservation usage, unchanged backing
  between sampling and advice, and no unrelated process-footprint decreases.
- Regression tests: `MemTestOracleRegressionTest.reservationHeadroomMayPayForMetadata` accepts the
  worked whole-unit reservation example while rejecting a slab-sized refund that leaves the
  mapped account uncovered. `idleSlabsMayNotShrinkBeforeShutdown` still rejects shrinking mapped
  slabs. `rechargeOracleSeparatesAdviceAccountingFromFirstTouch` accepts a 1 MiB unrelated decrease
  before touch with reclaimed backing or after advice with resident backing, while rejecting
  resident no-op advice and an insufficient first-touch delta. The focused command is
  `./gradlew :sirix-core:test --tests io.sirix.cache.MemTestOracleRegressionTest --tests io.sirix.cache.CompactImageAccountTest --tests io.sirix.cache.PlatformReleaseSemanticsTest`.
  These are test-only changes, outside PIT's production-code mutation targets; no pre-fix run is
  claimed for these additions.
- Correction: Only mapped slab bytes have a watermark; current account coverage is checked after
  every observed transition and close. Lease release still preserves commitment as required for a
  warm pool. The macOS test now samples residency after recharge and before any touch, so backing
  reclaimed before advice cannot activate the resident-only assertion. Both footprint delta checks
  retain their existing slack, and the first-touch check remains unconditional. Real macOS behavior
  still requires the macOS lane; the step-3 scenarios were still gated when this round was written.
- Lesson: Preserve the specified resource, not unused reservation headroom; sample a prerequisite
  after the operation when that operation cannot recreate it; bound process-wide deltas without
  demanding exact monotonicity from unrelated memory owners.
