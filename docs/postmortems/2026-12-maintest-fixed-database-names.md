# Bug: query-shell tests reused fixed database names across Gradle runs

- Fix / issue: branch `ci/fix-flaky-tests` (this write-up).
- Symptom: `./gradlew :sirix-query:test --tests io.sirix.query.MainTest --rerun` passed once,
  then failed on a second invocation without `clean` with SIRIXDBF0006 (database already
  exists). Neighbours that isolate via JUnit `@TempDir` did not flake this way.
- Trigger: any second run of `MainTest` in the same module build directory. Query tests set
  `user.home` to that build directory, so `jn:store` writes under `build/sirix-data`.
- Root cause: three tests stored into the fixed names `script-session`, `shell-ci` and
  `shell-failure` and never dropped them. `jn:store` refuses a name that is already taken
  (`SIRIXDBF0006`) rather than replacing the database.
- Why tests missed it: CI typically starts from a clean checkout, so the leftover directories
  were absent. `--rerun` without `clean` is the case the tests did not cover.
- Regression test: `MainTest` (`interactiveQueriesRenderRecoverFromErrorsAndCloseTheirTerminal`,
  `interactiveShellReturnsToThePromptAfterAnyQueryFailureWithoutApplyingItsUpdates`,
  `queryScriptsRunEveryBlankLineSeparatedQueryInOneSessionAndReportFailuresInTheStatus`).
  Each now stores under `@TempDir`. Running the class twice without `clean` passes after the
  fix; before it, the second run failed with SIRIXDBF0006.
- Lesson: see [Lessons](../LESSONS.md). The Python `HTTPError` `ResourceWarning` that
  sometimes landed in `test_doc_references` stderr is the same failure mode as
  [Captured output and stray finalizers](2026-12-captured-output-and-stray-finalizers.md);
  this change closes the response where it is caught.
