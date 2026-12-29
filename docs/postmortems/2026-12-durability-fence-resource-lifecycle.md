# Bug: replacement and cleanup ended a durability fence early

- Fix / issue: TXN-705, review R1.
- Symptom: a writer could force uncertain files after a failed replacement or removal without reopening the database.
- Trigger: a failed commit, session close, then a rename or removal that fails or is undone.
- Root cause: recovery bookkeeping owned fence retirement even though its callers also invalidate caches before filesystem changes. Path-keyed fences also did not follow resource identity through relocation. Publication admitted uncertain staging.
- Why tests missed it: replacement failure tests used healthy targets; unknown-outcome tests did not cross replacement or failed-removal boundaries.
- Regression test: ResourceReplacementTest.failedReplacementRetainsTheTargetsFence, failedStagingRemovalRetainsItsFence and uncertainStagingCannotPublish exercise admission and storage barriers against TXN-705. Focused `:sirix-core:test` execution selecting ResourceReplacementTest, DurabilityFenceTest and ResourceReplacementRetirementWorkBudgetTest passed, including the build’s prerequisite allocation checks. No pre-fix execution was run in this review round, which permits verification only after all edits.
- Lesson: [resource fence ownership](../lessons.d/durability-fence-resource-lifecycle.md).
