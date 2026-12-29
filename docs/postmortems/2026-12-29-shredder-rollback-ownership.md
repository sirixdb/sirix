# Bug: failed shredder creation gives up ownership too early

- Fix / issue: R1 and R2, JAPI-311.
- Symptom: rollback could delete a later user's committed resource; a failed Wikipedia constructor left its name locked and unavailable for retry; a failed `JsonShredder` import left its input file open, which Windows then refuses to delete.
- Trigger: fail a load, then open and commit after its database handle closes; or construct a Wikipedia importer with a missing input.
- Root cause: rollback was outside the ownership lifetime, and the public constructor acquired ownership before entering any failure cleanup scope. The importer now owns its database on every path, with one cleanup for its constructor and its import.
- Second root cause: `JsonShredder` closed its reader only through a complete load.
- Why tests missed it: CLI failure tests checked eventual absence without exercising a user at ownership release; the public constructor test was disabled.
- Regression test: `TakenShredderTargetTest.rollbackFinishesBeforeAnotherUserCanCommit` and `wikipediaConstructorFailureLeavesTheNameFreeForRetry`; `aFailedImportLeavesTheTargetFree` also checks that the input is closed; focused Gradle verification is recorded by the review phase. The old close callback commits before deletion, and the old constructor leaves its target behind.
- Lesson: keep ownership through rollback and cover construction failure as well as operation failure; see [lesson fragment](../lessons.d/shredder-rollback-ownership.md) for collection into [LESSONS.md](../LESSONS.md).
- Vision check: preserves committed data and the single ownership route without adding work to record, read, or query paths; no new default.
