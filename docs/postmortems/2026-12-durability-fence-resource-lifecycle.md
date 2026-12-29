# Bug: replacement and cleanup ended a durability fence early

- Fix / issue: TXN-705, review R1.
- Symptom: a writer could force uncertain files after a failed replacement or removal without reopening the database.
- Trigger: a failed commit, session close, then a rename or removal that fails or is undone.
- Root cause: recovery bookkeeping owned fence retirement even though its callers also invalidate caches before filesystem changes. Path-keyed fences also did not follow resource identity through relocation. Publication admitted uncertain staging.
- Why tests missed it: replacement failure tests used healthy targets; unknown-outcome tests did not cross replacement or failed-removal boundaries.
- Regression test: ResourceReplacementTest covers a failed first or second move with restoration, a failed removal of superseded and staged resources, a failed cleanup of a creation, the refused publish of an uncertain staged resource or companion, and the companion's fence when a paired publication is undone. ResourceReplacementForkedJvmTest reads the old resource in a new process after a crash at every step of the refused publish. Against the production code before the repair every one of these cases fails. A normal replacement, also of an uncertain target, leaves no fence behind and passes with either code.
- Lesson: [resource fence ownership](../lessons.d/durability-fence-resource-lifecycle.md).
