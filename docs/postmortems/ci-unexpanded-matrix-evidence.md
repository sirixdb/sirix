# Bug: skipped matrix placeholders aborted the CI verdict

- Fix / issue: PR #1733, CI verdict and Compile and package.
- Symptom: the verdict exited without publishing JSON after the build failed Spotless.
- Trigger: multiple platform matrix jobs skipped after the build failed, producing the same
  unexpanded job name in the jobs API response for one attempt.
- Root cause: evidence uniqueness was checked for every API job name, including names that
  were never consumed as individual checks. The build independently failed because two changed
  corpus test files had not been passed through the configured formatter.
- Why tests missed it: retry fixtures used only expanded check names; the previous local
  corpus verification did not include Spotless.
- Regression test: `RetryEvidenceTest.test_unexpanded_matrix_records_do_not_abort_the_verdict`
  invokes the verdict interface with paginated placeholder records. Both complete and missing
  check cases failed before the fix (exit 2 instead of 0 and 1). The oracle is CONV-502: irrelevant
  placeholders cannot abort publication or stand in for missing planned checks. Existing retry
  tests retain rejection of duplicate declared checks and selection across attempts.
- Verification: `PYTHONPATH=.github/scripts/tests python3 -m unittest test_ci_scope`;
  `./gradlew :sirix-core:spotlessJavaCheck`. Spotless itself is the formatting oracle; no
  source-text formatting assertion is needed. All 56 scope tests passed. Five counterfactual
  mutations were detected by the retry behaviour suite: accepting placeholder duplicates,
  accepting declared-check duplicates, preferring older attempts, discarding dynamic part
  names, and accepting foreign-run evidence. Documentation references and fragment checks passed.
- Lesson: [lesson fragment](../lessons.d/ci-unexpanded-matrix-evidence.md), collected into
  [LESSONS.md](../LESSONS.md): scope evidence identity to the checks the verdict consumes.
