# Bug: A revert left the rollback-only marker set, so the reverted writer was unusable

- Fix / issue: descendant counts, step 2 (TXN-308, TXN-906); `AbstractNodeTrxImpl.revertTo` clears
  `rollbackOnlyCause` once the replacement writer is in place, as `rollbackInMemory` already did.
  Regression introduced by `efdd6265d` ("refuse to commit a half-done removal").
- Symptom: After a removal failed part-way, `revertTo(k)` returned normally and republished
  revision *k*'s records with *k*'s counts — and then every mutation and every `commit()` on that
  same writer was refused with `SirixUsageException: Transaction is rollback-only after a failed
  atomic operation; rollback is required`. The only escape was `rollback()`, which aborts a page
  transaction that no longer holds anything of the failure. A caller that recovered by reverting
  therefore lost the writer, and TXN-906's promise that revert needs no count-specific mechanism
  did not hold: the caller needed a second, count-specific recovery step.
- Trigger: on a counted resource, make one container's removal fail (`q`'s right-sibling key
  pointing at a record that does not exist), call `remove()` and catch the failure, then
  `revertTo(committedRevision)` and attempt any mutation. JSON and XML, `hashKind` NONE and
  ROLLING alike; `rollback()` instead of `revertTo` was unaffected.
- Root cause: `rollbackInMemory` and `revertTo` are the two lineage-severing operations. Both
  close the live `StorageEngineWriter` — whose transaction intent log holds every uncommitted,
  half-applied record — build a replacement from a committed base, and rebuild every piece of
  transaction-owned state that observed the discarded records: node hashing, `countMaintenance`,
  `pathCountMaintenance`, the node factory, the index listeners and `updateOperationsUnordered`.
  `rollbackOnlyCause` is the flag that says "that state is unsafe", and only `rollbackInMemory`
  cleared it. The asymmetry was unreachable until this step: before `efdd6265d` no counted path
  marked the transaction, so no revert ever ran with the flag set. The guard then fires on the
  *first mutation after* the revert (`assertRunning` -> `assertNotRollbackOnly`), not on the
  revert itself, which is why the revert looked successful.
- Why tests missed it: the two halves were tested apart. `NodeTransactionAbortLifecycleTest`
  exercises revert on writers that were never marked, and the marker's own suites
  (`RemovalFailureRollbackTest`, `NegativeDescendantCountRefusalTest`) recover by `rollback()`
  only. The one test that crossed the two, `AbstractNodeTrxImplTest.aHalfDoneRemovalIsDiscarded`,
  was written before the marker existed and did catch it — its four `REVERT` rows started failing
  the moment `efdd6265d` landed, and the fix round merged the marker without running them.
- Regression test: the four `REVERT` rows of
  `AbstractNodeTrxImplTest.aHalfDoneRemovalIsDiscarded` (JSON and XML, `COUNTS_NONE` and
  `COUNTS_ROLLING`).
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.node.AbstractNodeTrxImplTest'`.
  Without the fix those 4 of 16 fail with the `SirixUsageException` above, raised from the first
  mutation after the revert; with it all 16 pass.
- Lesson: when a guard flag is cleared by one recovery path, every other path that reconstructs the
  same state has to clear it too — otherwise the flag outlives the condition it describes and turns
  a successful recovery into a dead object. Add the flag's clearing site to each such path at the
  point the reconstruction completes, and cover the cross product (every way of raising the flag x
  every way of recovering), because a guard checked on the *next* call makes the recovering call
  itself look successful. See [LESSONS.md](../LESSONS.md).
