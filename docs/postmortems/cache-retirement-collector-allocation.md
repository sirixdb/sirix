# Bug: deferred retirement enlarged every publication's failure collector

- Fix / issue: [CI repair of the unified frame budget](https://github.com/sirixdb/sirix/pull/1578).
- Symptom: all nine core test lanes failed `HOTCommitAllocationBudgetTest`.
  Publication allocated 200 bytes against its existing 184-byte bound; one folded
  ancestor allocated 440 bytes against 424 bytes.
- Trigger: repeatedly publish a resident HOT page through `TransactionIntentLog.put`
  on HotSpot C2. Every publication transfers record-cache ownership through
  `ShardedPageCache.removeAndGet`, even when that cache has no mapping.
- Root cause: moving physical page retirement outside cache locks added three page
  references to `RetirementFailures`. Failure-only ownership transfer never uses
  them, but its collector grew from 16 to 32 bytes. That extra allocation occurs
  per publication, rather than only when a page actually needs deferred retirement.
- Invariant: deferred close must remain outside cache locks, while failure-only
  cleanup must retain its established allocation budget. Keep the small failure
  collector for `removeAndGet`, `remove`, and displaced-load cleanup; extend it
  only for operations which actually defer pages.
- Why tests missed it: focused concurrency tests proved lock ordering, but did not
  run the existing clean-JVM publication budget. Graal eliminated enough allocation
  to pass the same budget locally; CI's HotSpot C2 exposed the growth.
- Regression test: the existing
  `HOTCommitAllocationBudgetTest.publicationAllocatesAtMostItsPinnedContainerAndCacheRetirementBudget`
  and `normalizationPinsFoldAndPublicationCountsWithZeroWorkspace`. Run
  `JAVA_TOOL_OPTIONS=-XX:-UseJVMCICompiler ./gradlew --no-daemon :sirix-core:topTierAllocationBudgetTest --tests io.sirix.index.hot.HOTCommitAllocationBudgetTest`.
  The original source failed with 8,000,000 bytes for 40,000 publications; the split
  collector passed with the same bounds.
- Mutation evidence: the CI artifact also exposed omitted lazy-chunk accounting
  associations and unasserted ownership transitions. Admission tests now compare
  every entry point with live allocator slots, including retained arena payloads;
  cache tests cover pin rejection, replacement races, and sweeper failure propagation.
  Remove the obsolete constructor disposition rather than carrying a record for a
  method that no longer exists.
- Vision check: this restores the engine's cost contract without changing memory
  policy, revision visibility, caps, or the accepted step-2 performance decision.
- Lesson: [fragment](../lessons.d/cache-retirement-collector-allocation.md), collected
  into [LESSONS.md](../LESSONS.md).
