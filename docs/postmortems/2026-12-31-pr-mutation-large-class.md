# Bug: the mutation lane could not measure `SirixVectorizedExecutor`

- Fix / issue: requirement [CONV-205](../../spec/CONV-conventions.md#conv-205--pr-mutation-lane-mutant-scope),
  branch `fm/sirix-ci-mutation-large-class`.
- Symptom: every mutant on a changed line of `SirixVectorizedExecutor` was reported as
  `NO_COVERAGE`, whatever the tests do. No disposition can accept that status (CONV-202), so the
  mutation job of every pull request that touches the class was red.
- Trigger: a change of one line that a selected test covers, for example the comparison
  `activeCalls == 0` in `enterExecution`, which `SirixVectorizedExecutorLifecycleTest` checks.
- Root cause: PIT's coverage agent rewrites each target class and computes its stack map frames
  again. The bytecode library in PIT stops after a number of operations per method: 100 million in
  1.30.2, and 1 billion where PIT 1.31.1 sets its own limit. The largest method of the class needs
  2.8 billion with the coverage probes; no class of `sirix-core` needs more than 84 million. PIT
  then runs the class without probes, and to its report a class without probes looks like a class
  no test reaches.
- Why it stayed unnoticed: PIT reports the failure only on `System.err` of the coverage process, and
  a test can have replaced that stream. `FailedQueryReaderReleaseTest`, which the lane selects for
  this class, does replace it, and the log of the reproduction holds no message at all. The reporter
  did not read the message either, and took the statuses as a statement about the tests.
- Why tests missed it: the tooling's tests used small classes, and ran a newer PIT release than the
  lane (1.31.1 against 1.30.2).
- Fix: the lane's Java agent, which PIT hands on to its minions, raises the limit to 100 billion
  operations at the one constructor every limit passes through; PIT's limit on memory stays. The
  agent also records each class PIT cannot instrument. The reporter reads only that record,
  leaves out the statuses of such a class, and reports the module as *not measured* with the class
  and the reason. A process in which the agent cannot make its changes does not start.
  Each process creates the record even when no class failed. Its absence withholds all statuses
  and completion judgments. The judge also retains validated failure metadata from the part's
  results: previously it retained only the state and error, so losing the original record could
  let raw statuses reappear and drive disposition judgments.
- Regression test: `FrameOperationLimitTest` measures a generated class above both limits with real
  PIT in both releases: killed with the agent, not covered without it.
  `test_pr_mutation_uninstrumented.py` holds the verdict.
- Lesson: "not covered" is a statement about the tests only when the tool could look. Take the
  evidence from the component that failed instead of a log line, and run the tooling's tests against
  the release the lane runs. See [LESSONS.md](../LESSONS.md).
