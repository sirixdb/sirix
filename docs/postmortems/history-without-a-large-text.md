# Bug: A history that asks for a large text did not have one

- Fix / issue: found on 2026-12-30 by the loss proof on `1a4834890`; the commit that adds this file repairs it.
- Symptom: `WholeFormatHistoryDifferentialTest` failed for one of its 16 stores with "forms that the writer did not choose: ValueClass.OVERFLOW_TEXT".
  Every revision was equal to the model; no value was lost.
- Trigger: `-Dsirix.history.seed=830010`, `SLIDING_SNAPSHOT`, window 3. The same seed fails on the code before the merge of that day (`dd6c2e739`).
- Root cause: at its end the test demands that the stored pages have every form it is there for, a text on a page of its own among them. A record had such a
  text with a chance of 1 in 60. With 260 records about one store in 80 has none after the load, and the changes that follow seldom add one. Counted in the
  model, this store had no large text in any of its 22 revisions, so the writer had nothing to store in that form.
- Why tests missed it: the other seeds that were run had one in each store whose records are kept as rows.
- The same mistake a second time, found on 2026-12-31 by the same proof: `ModelHistoryConformanceTest.aPowerLossLosesNoCommittedRevision` with
  `-Dsirix.rowform.histories=1 -Dsirix.rowform.firstSeed=830001` failed for `DIFFERENTIAL` with "only 0 crashes". With one history it records the last
  two steps. Both were rollbacks, which write nothing, so there was no operation to lose the power at. A step is a rollback with a chance of 1 in 12, two
  of them in a row 1 in 144. The recorded part goes on now until a step has written a revision.
- Regression test: the test itself. One record of the first revision has a large text now, and no truncation removes that revision. The seed above failed before
  and passes after.
- Lesson: what a random test demands at its end, its input has to have for certain. Put it in by hand and leave the rest to chance. See
  [LESSONS](../LESSONS.md) (fragment `history-without-a-large-text`).
