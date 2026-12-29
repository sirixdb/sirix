# Bug: interrupted creation cleanup and lost rollback diagnostics

- Fix / issue: R1 and R2; TXN-617 and JAPI-311.
- Symptom: interrupted settings persistence leaves resources occupying the failed name; store exception translation hides a rollback failure.
- Trigger: interrupt a creation at the settings force, or import malformed input while database removal fails.
- Root cause: cleanup inherited the cancellation flag, so its own directory barrier failed before deletion. Creation exception translations selected the cause without retaining suppressed failures on its wrapper.
- Why tests missed it: existing creation fault injection raised I/O errors without interruption; store failure tests did not combine import failure with rollback failure.
- Regression test: `DatabaseCreationFailureTest.interruptedSettingsCreationLeavesThePathFree` exercises four creation APIs; `StoreCreationFailureTest.malformedImportRetainsTheRollbackFailure` exercises JSON string, path and partition imports and XML single/worker imports, including a reason without a nested cause. The uncorrected code leaves the interrupted path occupied or discards rollback diagnostics. Review verification runs these focused classes after all fixes.
- Lesson: [fragment](../lessons.d/creation-cleanup-diagnostics.md), for collection into [LESSONS.md](../LESSONS.md).
- Vision check: retains failure reasons and frees failed names without changing successful record, read or query work, or introducing a new default.
