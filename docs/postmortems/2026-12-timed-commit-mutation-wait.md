# Bug: missing timed commits exhaust the mutation lane

- Fix / issue: PR #1709, CI run 52569617173, mutation part 3.
- Symptom: the core analysis exhausted its 2,400-second share; its result stream recorded timed-out mutations of `commitForTimer`'s entry condition.
- Trigger: prevent a scheduled commit from running. Both TXN-705 timed-commit recovery tests then wait for an UNKNOWN outcome that can never arrive.
- Root cause: their shared `awaitFence` helper polled indefinitely. Each test relied on the broad 300-second class timeout instead of bounding its wait for the missing event. Repeated mutation executions consumed the module budget.
- Why tests missed it: normal runs always scheduled the commit; the missing-event path was only exercised by mutation.
- Regression tests: `UnknownCommitOutcomeRecoveryTest#theCloseReportsATimedCommitThatNobodyWaitedFor` and `#aMutationReportsATimedCommitAndTheCloseDoesNotRepeatIt`. Their oracle is TXN-705 clause 4: a timed commit reports uncertainty to the next owner operation. Both now fail locally when that prerequisite never occurs, using a ten-second liveness deadline, not a performance assertion.
- Related CI finding: Sonar's only reliability issue was the unscoped page returned by the conditional replacement probe. Explicit resource scopes now cover both the probed beacon and the fence-selected page; `Page.close` is a no-op, so the revision comparison and cost remain unchanged. Existing conditional replacement and recreated-session tests exercise this path.
- Vision check: no new default or engine behavior; these changes preserve historical visibility and keep verification of uncertain commits bounded.
- Lesson: [bound asynchronous test prerequisites](../lessons.d/timed-commit-mutation-wait.md), collected into [LESSONS.md](../LESSONS.md) at release.

## Local verification

- The ordinary core test task passed all 294 selected cases across `UnknownCommitOutcomeRecoveryTest` (62), `ResourceReplacementTest` (161), `RecreatedSessionFenceTest` (70), and `ConditionalWritePreconditionBudgetTest` (1), together with its default startup, allocation and narrow-vector prerequisites. Core Java formatting passed.
- Counterfactual: temporarily made `commitForTimer` return before committing, then ran the two timed-commit tests. Both failed at the new missing-barrier assertion (11.599s and 10.121s including fixture work). The temporary source change was restored in a `finally` block.
- Focused PIT of the timer entry condition completed in 62 seconds: two detected mutants, both `TIMED_OUT`; this is completion evidence, not assertion-kill evidence. The direct counterfactual above establishes the bounded assertion behavior independently of PIT's asynchronous instrumentation.
- The full divided CI analysis and hosted Sonar gate remain for the outer executor to rerun. The previously surviving advisory mutants and cancelled macOS job are not represented as resolved by this focused run.
