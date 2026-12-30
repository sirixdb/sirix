# Bug: a mutation part runs out of time and five changed lines have no test

- Fix / issue: https://github.com/sirixdb/sirix/pull/1709, CI run 52569617173, mutation part 3 and the verdict over all parts.
- Symptom: part 3 of the core analysis reached its 2,400 seconds after 46 judged mutants. The verdict also named five surviving mutants on changed lines: `LocalDatabase` (the fence is discarded after a removal, a staged resource is refused, both ways out of `moveDirectory`) and `InterruptedFirstCommitRecovery` (the open failure is kept as detail of the unknown outcome).
- Trigger: a change to classes that nearly every core test passes through.
- Root cause, survivors: the tests covered these places only through longer scenarios whose assertions did not depend on them. The behaviour itself was specified and correct.
- Root cause, time: two costs add up.
  - PIT starts a worker for each mutated class. The worker finds the tests by running every covering test class once (`Launcher.execute` in `JUnit5TestUnitFinder` of pitest-junit5-plugin 1.2.3). This cost is the same however fast a mutant is found.
  - A mutant then runs tests until one fails. For eleven changed places that took between 1,000 and 2,200 tests, because no short test stated their behaviour. Such a place costs minutes, and part 3 held several of them.
- Not the cause: the unbounded wait in the two timed-commit tests. PIT stops such a test after ten seconds plus its normal time. The wait was still a defect of the tests: they could only end by a timeout, never by an assertion.
- Why tests missed it: normal runs always schedule the commit and always reach the longer scenarios. Only the mutation run shows which behaviour has no direct test.
- Regression tests, from TXN-404, TXN-405, TXN-705 and TXN-706:
  - `LocalDatabaseTest`: when a removal, a failed removal or the next open ends the uncertainty of a resource.
  - `AbstractResourceSessionTest`: an uncertain outcome and a history in doubt refuse every kind of writer before it waits; only an open after an unfinished commit is reported.
  - `AbstractNodeTrxImplTest`, `FileChannelStorageTest`, `FileChannelWriterDeferredMetadataForceTest`: the writer repeats its report, a timed commit publishes, writers share channels until one breaks, a pending metadata force ends only by a force that succeeded.
  - `ResourceReplacementTest#stagingWhoseTruncationFailedCannotPublish` and `#anUncertainFirstCommitIsNotRepairedWhileItsFenceStands`.
  - `UnknownCommitOutcomeRecoveryTest`: its wait for the timed commit ends after ten seconds with the missing event named. This is a limit for a missing event, not a measurement of speed.
- Lesson: [state each refusal in a short test of its own](../lessons.d/timed-commit-mutation-wait.md), collected into [LESSONS.md](../LESSONS.md) at release.

## Local verification

The mutation command of the lane, limited to the places above, before and after the new tests:

| Place | Tests run before | Tests run after |
| --- | ---: | ---: |
| `AbstractResourceSession`, report of an unfinished commit when a session opens | 1,577 | 3 |
| `AbstractNodeTrxImpl`, repeated report of an unknown outcome | 468 | 2 |
| `FileChannelWriter`, a pending metadata force (mutant "always pending") | 1,545 | 1 |

The five survivors are found, and so are the 41 mutants of all listed places. No mutant ends by PIT's timeout any more.

The cost per mutated class shows in the last of these runs: for two classes PIT ran three tests in all, and still needed 8 minutes and 46 seconds after the coverage.

With the timed commit disabled by hand, both timed-commit tests fail at the assertion that names the missing event (11.6 and 10.1 seconds with their setup).

The time per mutated class remains. On GitHub it is about two thirds of the time of parts 1 and 2, which ran few tests per mutant.
