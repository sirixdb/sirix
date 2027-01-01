# Bug: a property test failed whenever its class ran twice in one JVM

- Fix / issue: the change that adds this file; found by the REST mutation lane of
  [#1687](https://github.com/sirixdb/sirix/pull/1687).
- Symptom: `RestPathSummaryProperty` passed in every test task, but the mutation lane reported five
  mutants as killed by it that no response can tell apart, and refused their reviewed dispositions.
- Trigger: a second run of the class in the same JVM. PIT runs the selected tests once per mutant and
  reuses its worker process. The property joined the lane when it was annotated with `@Verifies`.
- Root cause: the companion object created the server's address, the signal that stops the server and
  the expected history once per JVM, while `@BeforeContainer` and `@AfterContainer` start and stop the
  server once per run. On the second run the address was already completed with that of the stopped
  server, the stop signal was already given, and the expected history still held the first run's
  revisions, so the property failed whatever the code under test did.
- Why tests missed it: a Gradle test task runs a class once per JVM. The setup was copied from
  `OpenApiReadProperty` and `XmlLimitedReadProperty`, which have the same fault but are not selected by
  the lane.
- Regression test: `pr_mutation.py run --blocking --only sirix-rest-api` runs the class many times in
  one process. Before the fix it reported 47 of 49 mutants killed and five contradicted dispositions;
  after it, 42 killed and seven accepted, and no kill came from the property. For the two older classes
  a temporary test ran each of the three classes twice through the JUnit launcher: both older classes
  failed on their second run before the fix, and all three pass both runs after it.
- Lesson: [row](../lessons.d/property-state-across-runs.md) for `../LESSONS.md`.
