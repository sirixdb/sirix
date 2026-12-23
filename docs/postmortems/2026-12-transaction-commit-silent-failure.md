# Bug: internal commit reports success after participant failure

- Fix / issue: [JAPI-108](../../spec/JAPI-java-api.md#japi-108--resource-local-transaction-scope).
- Symptom: `Transaction.commit()` returned the facade after a veto and compensation. The caller
  could acknowledge a commit even though the resources contained only their old revisions. A
  compensation exception masked the original failure and left the facade pending. Manager close
  could also skip independent transactions because a commit changed the set being iterated.
- Trigger: enlist three synchronous writers with different initial heads, then veto any one of
  their commits. Inject an error during rollback or truncation, or close a manager with multiple
  pending transactions.
- Root cause: the facade recorded the failed index for undo but discarded the exception, then
  shared the success return with the failed path. Cleanup had no failure isolation or terminal
  deregistration. The manager iterated the same set that successful completion mutated. Treating
  every exception as a pre-publication failure would introduce a second false acknowledgement,
  because storage can throw after publishing a durable beacon.
- Why tests missed it: `TransactionImplTest` checked the compensated heads after reopen but expected
  a normal return. It did not assert what the caller learned, inject cleanup failures or exercise
  several manager entries.
- Regression test: `TransactionImplTest.vetoRestoresEveryResourceToItsOwnHead` first asserted a
  thrown `SirixException` and failed at all three veto positions on the previous implementation
  (`Expected io.sirix.exception.SirixException to be thrown, but nothing was thrown`). Run
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.TransactionImplTest'`.
  The final test sources use the new outcome type, so the failing-before run was performed
  before introducing the type (the CONV-308 case where the final tests cannot compile on main).
  `TransactionFailureConformanceTest` adds cleanup and manager retry cases,
  `TransactionCompensationPropertyTest` the generated participant counts and veto positions;
  `PostDurableCleanupFailureTest` distinguishes known durable success from uncertain publication.
- Lesson: for a failed commit, verify both the caller-visible failure and the contents of reopened
  resources. Exercise secondary cleanup faults and repeated shutdown to ensure the original attempt
  cannot silently replay. See [Lessons](../LESSONS.md).
