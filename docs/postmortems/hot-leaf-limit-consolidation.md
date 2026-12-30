# Bug: HOT consolidation bypassed a configured leaf byte limit

- Fix / issue: [FMT-237](../../spec/FMT-disk-format.md#fmt-237--change-log-slab-columns) and
  [FMT-604](../../spec/FMT-disk-format.md#fmt-604--aggregate-part-chunks-limits-and-refusals).
- Symptom: the maintenance cadence could merge two legal leaves into a page larger than the writer's
  configured ordinary-slot limit. Subsequent growth could split that page again, increasing publication
  work and what must be stored when fragments leave the restore window. The keys and values remained intact.
- Trigger: a three-child block containing a paired set of aggregate leaves with two full chunks each,
  or change-log leaves whose combined size exceeds the applicable same-slab or mixed-slab limit.
  A changed slot triggers the local-parent consolidation pass.
- Root cause: `exceedsLeafLimit` applied the writer's byte policy to the insertion path, but
  `consolidateLeafParent` supplied only the target entry count to `consolidateNodeLeaves`.
  That path measured physical frame capacity by pouring both inputs into a new leaf. The ordinary-slot
  bound also changes when combining keys shortens their common prefix or crosses a slab boundary.
- Why tests missed it: the storage tests checked the size of the leaves after inserts, and the
  consolidation tests exercised generic frame capacity. Neither drove the configured writer policies
  through local consolidation at a deliberately short cadence across repeated publications.
- Regression test: `HOTLeafLimitConsolidationTest.consolidationRespectsLeafBytesAcrossPublications`,
  `./gradlew :sirix-core:test --tests io.sirix.index.hot.HOTLeafLimitConsolidationTest -PerrorProne=true`.
  Before the repair, all 16 above-limit cases failed with two children where three must remain,
  while all 12 legal-merge controls passed. The cases cover all four versioning strategies,
  prefix shrink, the exact aggregate limit, the two change-log limits, and eight further publications
  checked against every stored slot.
- Lesson: carry a writer's leaf-capacity policy through every path that creates a replacement leaf.
  Evaluate the resulting prefix and live ordinary-slot bytes before constructing its frame, and exercise
  maintenance separately from insertion with the real writer's configured policy.
  See [LESSONS.md](../LESSONS.md).
