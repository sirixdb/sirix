# Bug: checks of merged commits cancelled on main

- Fix / issue: the pull request that adds
  [CONV-503](../../spec/CONV-conventions.md#conv-503--a-new-push-ends-the-older-run-of-its-pull-request);
  found while measuring the use of the runners.
- Symptom: a push to `main` cancelled the native-library checks of the commit before it, so commits of
  `main` have no result for them. Among the last 100 runs of each workflow: run
  [51757842376](https://github.com/sirixdb/sirix/actions/runs/51757842376) of
  `native-library-smoke.yml`, runs
  [51757842331](https://github.com/sirixdb/sirix/actions/runs/51757842331) and
  [51757789706](https://github.com/sirixdb/sirix/actions/runs/51757789706) of `native-library.yml`.
- Trigger: two merges to `main` within the running time of the workflow.
- Root cause: `concurrency.group` was built from `github.ref` and `cancel-in-progress` was `true` for
  every event. A pull request has a ref of its own, so the group means "this pull request" there; on
  `main` the same expression means "every commit of main", and cancelling ends the check of a commit
  that stays in the history. The Sonar job of `gradle.yml` had the same group.
- Why tests missed it: nothing read the `concurrency` blocks. A cancelled run is neither a failure nor
  a reported gap.
- Regression test: `SupersededRunTest` in `.github/scripts/tests/test_ci_scope.py`
  (`python3 -m unittest test_ci_scope.SupersededRunTest` in that directory) reads every workflow. With
  the workflows of `main` before the fix it fails for `dco.yml`, `gradle.yml`, `native-header.yml`,
  `native-library-smoke.yml` and `native-library.yml`; with this change it passes. `fail_before.py`
  records Gradle tests only, so there is no manifest entry.
- Lesson: cancel only for the event the cancellation is meant for; see
  [the lessons](../LESSONS.md).
