# Bug: slot relief overlooked secondary record-page frames

- Fix / issue: MEM step 1 review R5 and R6 on `fm/sirix-unified-pool-step1`.
- Symptom: class-specific eviction skips a cached page whose sidecar or column table could recycle
  the requested frame; heap-only mini pages can instead qualify through their cache weight.
- Trigger: cache a page with a 64 KiB row frame and a smaller sidecar or column allocation, then
  request eviction of the secondary allocation's class. Shared column tables must remain ineligible
  until the cached page becomes their final owner.
- Root cause: record-page classification modeled one frame, although teardown releases multiple
  allocations. The interface's weight-based fallback also conflated cache accounting with ownership.
  RegionTable retains replaced payload allocations until its final close, so inspecting only current
  visible payload slices would still omit recyclable frames and decoder slack.
- Why tests missed it: concrete record-page tests covered only the row frame; pressure-routing tests
  used single-frame stubs. The HOT backing-frame regression checked classification and promotion
  without exercising its cache consumer. No test combined secondary ownership with actual eviction.
- Regression tests: `KeyValueLeafPageSecondaryFrameReliefTest` checks real cache eviction for sidecar
  growth and all column frame classes, final-owner transitions, replaced/cleared payload allocations,
  deferred materialization, and external/confined-arena exclusions. `HOTLeafPageFrameClassTest` and
  `ShardedPageCacheFrameClassEvictionTest` check backing-frame eviction and heap-only exclusion.
  Existing concrete-page and pressure-routing assertions remain intact; frame-holding test stubs
  now declare their ownership explicitly. The independent oracle is MEM-103: eviction qualifies
  exactly when page teardown can recycle a frame of the requested class. No failing-before run was
  performed because this review requires all fixes before verification.
- Verification command: `/home/johannes/IdeaProjects/firstmate/data/tools/heavy.sh ./gradlew :sirix-core:test`
  with filters for the above suites, `KeyValueLeafPageFrameClassTest`, `BufferManagerImplPressureTest`,
  `FrameStarvationTest`, and `RegionTableTest`; unrelated isolated prerequisite tests are excluded.
- Vision check: fixes pressure recovery using existing allocation and ownership records. Point-get,
  lookup, payload access, allocation, and same-class reuse code remain unchanged, preserving the
  applicability of the author's run-3 allocation and latency evidence. Uses the approved
  class-specific slot-relief policy.
- Lesson: enumerate everything teardown releases and distinguish the last owner from a borrower.
  See [the updated fragment](../lessons.d/frame-transfer-lifecycle.md), collected into
  [LESSONS.md](../LESSONS.md).
