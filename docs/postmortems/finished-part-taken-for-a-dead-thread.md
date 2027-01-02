# Bug: a finished background commit is taken for one whose thread has died

- Fix / issue: case 16 of the [loss search](../../LOSS-SEARCH.md); TXN-707 clause 3.
- Symptom: a transaction that commits in the background refuses every further call with "Transaction is terminal after a
  durable commit cleanup failure". The log says "was given up in step DURABLE: its thread has ended". All revisions are
  right; the changes that came after the last commit are lost with the transaction, which says so at its close.
- Trigger: `KEEP_OPEN_ASYNC_COMMIT`. A commit, a rollback or the next automatic commit waits for the background part of
  the one before, and the part finishes between two reads of the waiting call. The window is a few instructions, so it
  needs a machine with more threads than cores. Seed 59500340 hit it once in the search and in none of more than 80
  repetitions.
- Root cause: the part first marks itself as finished and then gives its slot back. The waiting call asked `isFinished()`, got
  no, then asked `isRunning()`, got no as well, because the part had finished in the meantime, and found the slot still
  taken. It concluded that the thread had died without giving the slot back.
- Repair: the call asks one question, `isAbandoned()`: the thread has ended and the part is not finished. It reads the
  thread first. Whoever sees that a thread has ended sees all that it did, so "not finished" is then final.
- Since when: since the wait has a bound (TXN-707). Main has no such code.
- Why tests missed it: the tests stop the part at its steps, and there was no stop between its end and the return of the
  slot. The model of the pipeline makes the two one step, so it could not show the fault either.
- Cost: one volatile read more for each commit in the background and one for each look of a call that waits. A commit whose
  background part has ended by itself takes the slot without a look, as before.
- Stored bytes: unchanged.
- Regression test: `BackgroundCommitTest.aPartThatFinishesDuringALookIsNotGivenUp` (JSON and XML, both fail before with the
  error of the search) and `onlyAPartWhoseThreadEndedInsideItIsAbandoned` (the five states a part can be in).
- Mutants of `isAbandoned`: without "finished" and without the test for a part that was not started, one test fails each;
  with the thread taken the other way round, and never abandoned, the tests of lost threads run into their time limit.
- The model [Pipeline.tla](../model-checking/pipeline/Pipeline.tla) made the end of the part and the return of the slot one
  step. They are two now: `MC_hunt_finished_given_up` shows this fault with the old rule, and `MC_repaired_look_once` has
  none. The finer model found [the next one](part-given-up-as-it-goes-on.md).
- Lesson: two looks at a state that another thread changes do not add up to one
  ([lesson](../LESSONS.md), fragment `finished-part-taken-for-a-dead-thread`).
