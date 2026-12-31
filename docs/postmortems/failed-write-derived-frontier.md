# Bug: fault sweep counts startup maintenance as program writes

- Fix / issue: PR #1747, macOS core-non-index CI failure.
- Symptom: `FailedWriteConformanceTest` reported that operations 59 and 60 were not reached in the FILE_CHANNEL JSON_DERIVED commit sweep.
- Trigger: opening the copied fixture starts derived maintenance before the test pauses it. Different scheduling between reference collection and replay changes how much startup work remains.
- Root cause: pausing waits for active maintenance, but does not establish a fixed frontier. The sweep armed its operation counter immediately after pausing, so reference and replay could count different remaining startup writes.
- Why tests missed it: the reference and replay usually won the same race on other runners.
- Regression test: the existing `FailedWriteConformanceTest.everyFailingWriteOfACommitKeepsTheCommittedRevisions` requires every numbered operation to be reached and independently checks committed historical documents, indexes and aggregates (TXN-706). CI run 52889822207 supplies the failing-before evidence. Both reference collection and replay now drain paused startup maintenance before arming faults; the tested program and its failure assertions remain intact. Local focused execution passed all 15 cases with zero failures/errors on Linux (JDK 25). Reproduce with `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.FailedWriteConformanceTest.everyFailingWriteOfACommitKeepsTheCommittedRevisions'`; local execution omitted unrelated test-task dependency forks with an initialization script.
- Lesson: establish a common background-work frontier before numbering fault-injection operations; a pause alone does not establish one. See [lessons](../LESSONS.md).
