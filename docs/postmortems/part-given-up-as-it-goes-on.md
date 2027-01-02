# Bug: a background commit is given up at the moment in which it goes on

- Fix / issue: case 18 of the [loss search](../../LOSS-SEARCH.md); TXN-707 clause 3.
- Symptom: a call waits for a commit in the background that has made no progress for the stall time (120 seconds unless it
  is set). The commit goes on just then. Three outcomes, by the step that had stalled:
  - before the hardening: "the outcome is unknown", and the resource takes no write until it is reopened, although nothing
    has failed;
  - between the hardening and the commit point: "Revision N is durable, but the thread that publishes it stands still", and
    the transaction ends, although it is published a moment later;
  - behind the commit point: "Transaction is terminal after a durable commit cleanup failure". The commit is complete.
- What is lost: the changes after that commit, with the error. Every revision that was committed is right.
- Trigger: a step that takes as long as the stall time, and ends within the few instructions between the look of the waiting
  call and its decision. Rare, and a slow disk is where it happens.
- Root cause: the call read the step, compared its age with the stall time, and then gave up the *part*, in whatever step it was
  by then. `giveUp()` did not ask whether the part had finished either.
- Repair: the call gives up the *step* it has waited for. `BackgroundCommit.giveUp(step)` refuses if the part has left that step
  or has finished, in the same monitor in which the part goes on; the call then looks again, and a new step has its own time.
- How it was found: not by the search but by the model [Pipeline.tla](../model-checking/pipeline/Pipeline.tla), after each look of a
  waiting call had become a step of its own (`MC_hunt_late_given_up`, `MC_hunt_next_step_given_up`). A test of the product
  then confirmed it.
- Since when: since the wait has a bound (TXN-707). Main has no such code.
- Why tests missed it: they stop a part for good or let it go on before the time runs out, never in between.
- Found with it, without harm: a page that is written before its commit waits while the revision before it is hardened
  (TXN-703). After a *failed* hardening it did not wait any more, although a beacon may name that revision. Every caller waits for
  the hardening first, so nothing could go wrong today; the guard now asks whether the revision is published.
- Cost: one uncontended monitor for each commit in the background; the guard reads the head in place of the pending root,
  once per revision. No allocation is added where nothing is given up.
- Stored bytes: unchanged.
- Regression tests: `BackgroundCommitTest.aPartThatGoesOnAsItsTimeRunsOutIsNotGivenUp` (three steps, JSON and XML: all six fail
  with the old rule), `onlyTheStepThatWasWaitedForIsGivenUp`, and
  `SuccessorOfHardeningCommitTest.aPageHandedOverAfterAFailedHardeningStaysInMemory` (fails before). Mutants: without the
  question for the end three tests fail, without the comparison of the step five.
- Lesson: a decision that was made outside a lock has to be checked inside it
  ([lesson](../LESSONS.md), fragment `part-given-up-as-it-goes-on`).
