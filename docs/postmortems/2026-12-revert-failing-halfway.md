# Bug: a revert that fails halfway leaves a transaction that looks usable

- Fix / issue: finding 9 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-403](../../spec/TXN-transactions-durability.md#txn-403--revert-appends-without-rewriting-history).
- Symptom: `revertTo` failed with a read error. The next `commit` ended in `AssertionError: Transaction is already
  closed!`, not in a message that says what to do.
- Trigger: any failure while `revertTo` opens the old revision, for example one bad read.
- Root cause: `revertTo` closes the page writer with the staged changes and then creates another one. `rollback` does the same
  and marks the transaction when the second step fails. `revertTo` did not, so the state stayed `RUNNING` with
  a closed writer, or with a new one whose indexes and hashes were still the old ones.
- Harm: the staged changes are lost, which is what a revert does to them. The first failing read is enough to show
  the fault; the test ended there on the old code, so what a commit after a later failure stored is not known.
- Why tests missed it: reverts were tested on a working disk only.
- Regression test: `FailedRevertConformanceTest` lets each read of a revert fail in turn, for JSON and XML, and goes
  on with a rollback, a second revert or a close.
- Repair: the same mark as after a failed rollback; both use one method.
- Siblings: the successor of a commit is created the same way; its failure ends the writer already (TXN-307).
- Lesson: see [LESSONS.md](../LESSONS.md): two operations that replace the same object share their failure path.
