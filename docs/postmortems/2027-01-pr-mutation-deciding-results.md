# Bug: A mutation result depended on the mutant that ran before it

- Fix / issue: branch `claude/sirix-pit-mutation-check-e21x3n`;
  [CONV-208](../../spec/CONV-conventions.md#conv-208--a-mutation-result-that-decides-is-confirmed-alone),
  [CONV-209](../../spec/CONV-conventions.md#conv-209--a-refused-download-is-repeated-before-the-analysis-fails).
- Symptom: the same code was green in one run of the mutation check and red in the next. The mutant
  `AbstractHOTIndexWriter.tryBranchIncremental` [1560] has no effect; it was `KILLED` in run 53233188844 by
  `TemporalAggregatePublicationWorkBudgetTest.aPublicationReadsNoMorePagesAfterManyOthers` and `SURVIVED` in
  run 53269627532. `NodeHistoryEncoder.addRuns` [47] has an `equivalent` entry; it was `SURVIVED` in the first
  run and `KILLED` in the second, by a test with one list, which cannot reach the changed boundary. Besides,
  parts 19 and 47 of 115 failed in the second run, and part 29 of 116 in the first, before any mutant ran.
- Trigger: a class with more than one mutant whose tests leave state in the process, and a repository that
  answers 429 or 5xx when a hundred parts fetch PIT at once.
- Root cause: PIT gives all mutants of a class one test JVM and runs them one after another. It orders the
  tests by their measured time, which differs from run to run. What a test leaves under one mutant (the
  encoder of a thread, pooled pages, caches) is there for the next one, so a result is a statement about the
  mutant and everything that ran before it. The reporter took it as one about the mutant alone. For the
  downloads: the jobs restore a cache that holds no PIT, and Gradle 9.9.4 asks three
  times for a refused file within about three seconds and then fails the build.
- Why tests missed it: every test of the reporter gave it a finished report, and every test with the real PIT
  used a class whose tests keep no state. Nothing ran the same mutant twice.
- Regression test: `LoneConfirmationTest` runs the pinned PIT over a class in which one mutant leaves a mark
  that makes the test of another fail: without the second run a mutant without an effect is `KILLED`.
  `test_pr_mutation_confirmation.py` (`ConfirmationTest`, `RefusedDownloadTest`) gives the reporter one planted
  case for each rule. On these cases the script of 25f4ecdbf4 is red for a survivor that a test finds alone, red
  for an equivalent mutant that only another one's traces killed, and red for a part whose first download was
  refused; it is red too, but for the wrong reason, when the second run cannot finish, where the new one
  reports an error of the part.
- How often: 1 of 1,538 first results `KILLED` and 1 of 32 first results `TIMED_OUT` in four classes were wrong;
  both mutants have an entry ([numbers](../VERIFICATION.md#what-the-lane-cannot-see)).
- Lesson: [a result of a shared process is not a result of one change](../lessons.d/pr-mutation-deciding-results.md).
