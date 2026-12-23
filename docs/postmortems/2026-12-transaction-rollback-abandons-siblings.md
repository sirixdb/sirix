# Bug: a failed abort left the facade registered for a later commit

- Fix / issue: [JAPI-108](../../spec/JAPI-java-api.md#japi-108--resource-local-transaction-scope).
  Found by review of the [silent commit failure](2026-12-transaction-commit-silent-failure.md) fix.
- Symptom: `Transaction.rollback()` and `close()` stopped at the first participant whose rollback
  threw. Later writers kept their pending changes, and the facade stayed registered.
  `TransactionManager.close()` then called `commit()` on the aborted facade: an abort became a
  commit attempt, which publishes an empty revision for an idle writer (JAPI-107). When a
  participant was closed, the manager close failed on every retry. The facade is internal
  (`LocalDatabase.beginTransaction` refuses), so no user could reach this.
- Trigger: enlist several writers, make the rollback of one fail (a closed writer, a writer that is
  terminal under TXN-307, or an injected fault), roll back the facade and close its manager.
- Root cause: the abort had no failure isolation and no terminal cleanup. `rollback()` iterated with
  `forEach`, and it cleared and deregistered only after every rollback had succeeded. A second site
  had the same effect: the callback check runs first and asks each participant for its session, but
  a closed writer refuses to name it. The abort therefore ended before the first rollback, and its
  exception looked like a callback refusal, which must leave the facade pending.
- Why tests missed it: the commit fix specified terminal cleanup only "once a commit attempt
  starts". Its tests injected rollback faults only as compensation after a failed commit. No test
  made the rollback of an explicit abort fail, and none enlisted a closed writer.
- Regression test: `TransactionFailureConformanceTest.managerCloseCommitsNoParticipantOfAnAbortedFacade`
  failed on the previous implementation with `NeverWantedButInvoked`, because the manager committed
  the aborted participant. `rollbackContinuesPastAFailingParticipant` and
  `closeRollsBackTheSiblingsOfAClosedParticipant` failed at all three positions. Run
  `./gradlew :sirix-core:test --tests 'io.sirix.access.trx.TransactionFailureConformanceTest'`.
  `PostDurableCleanupFailureTest.rollbackContinuesPastATerminalParticipant` covers a terminal writer
  on real storage, and `TransactionCompensationPropertyTest` covers generated participant counts and
  failing subsets.
- Lesson: when one exit path of a coordinator gains terminal cleanup, specify and fault-inject every
  exit path, including the checks that run before the work. See [Lessons](../LESSONS.md).
