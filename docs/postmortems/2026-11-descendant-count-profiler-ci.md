# Bug: descendant-count profiler evidence omitted from CI

- Fix / issue: PR #1526; CI run 46253164958.
- Symptom: the changed-source PIT job reported four surviving mutants and one uncovered mutant
  in `OperationAllocationProfiler`; both Sonar checks failed on 0% new-code coverage.
- Trigger: adding the TXN-908 profiler as the benchmark module's first main source and test.
- Root cause: the profiler test covered an already-enabled JVM with positive allocations, but
  omitted valid zero-byte samples, initially disabled accounting and JMH's description interface.
  The coverage-producing CI lane also omitted the benchmark module's tests, report and upload,
  so Sonar analyzed that source without its coverage evidence.
- Why tests missed it: positive-only allocation evidence could not distinguish rejecting zero
  or failing to enable accounting. Local tests did not exercise the CI report handoff.
- Regression test: `OperationAllocationProfilerTest` executes the public JVM accounting boundary
  and JMH profiler interface. Its independent oracles are TXN-908's per-operation allocation
  contract, the JVM's zero/-1 counter semantics and JMH's single-shot measurement settings.
  It also refuses unsupported accounting and measurements that cannot represent one operation.
  Run `./gradlew :sirix-benchmarks:test :sirix-benchmarks:jacocoTestReport -PerrorProne` and the
  scoped PIT command in `docs/VERIFICATION.md`. The original hosted report records 15/20 kills;
  the fixed suite passes all six tests and kills all 20 mutants with no uncovered mutants.
  JaCoCo reports 26/28 lines and 16/20 branches covered (87.5% combined). A parsed workflow
  check verifies task selection and copies the generated XML reports through the configured
  artifact upload/download paths; hosted Sonar reanalysis remains with the outer executor.
- Lesson: include a newly analyzed module in every coverage handoff boundary, and derive counter
  tests from zero, disabled and unsupported states as well as positive samples. See the
  [lesson fragment](../lessons.d/descendant-count-profiler-ci.md) and [lessons index](../LESSONS.md).
