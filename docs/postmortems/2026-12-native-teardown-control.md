# Bug: shutdown omission rejects GraalVM's diagnostic abort

- Fix / issue: PR #1534, [failed smoke job](https://github.com/sirixdb/sirix/actions/runs/46725868765/job/142923550079).
- Symptom: normal core callers pass data, shutdown and teardown checks; the
  deliberately omitted shutdown hook fails the smoke job with status 134.
- Trigger: Oracle GraalVM 25i5, C caller compiled with `OMIT_SHUTDOWN`, after
  successful create/write/reopen returning 42.
- Invariant / scope: both core and query omission controls must recognize a
  snapshot-worker teardown failure after successful data work, whether the
  watchdog kills the stuck runtime or the runtime aborts dumping its laggard.
  Normal callers still require unforced exit zero; constructor omission checks
  still require their matching reflection failure and exit 92.
- Root cause: the oracle equated the expected lifecycle failure with one
  termination mechanism (watchdog SIGKILL, 137). The hosted stderr contains
  `Teardown is taking too long`, a native `sirix-snapshot-append-1` laggard record,
  then `Fatal error: could result in deadlocks otherwise` while dumping that
  worker. GraalVM aborts (SIGABRT, 134) before the watchdog fires. All required
  observations were present, but the status equality rejected them.
- Why tests missed it: previous native runs exercised watchdog termination;
  no deterministic test exercised the log/status acceptance contract separately.
- Regression test: `python3 -m unittest discover -s tests/native -p test_teardown.py`
  executes the shared evidence checker against emitted-output fixtures derived
  from the smoke contract and hosted failure. With the old status predicate,
  both core/query abort cases fail. After the fix, both signals pass only with
  data result 42, teardown entry, warning and native snapshot-worker record;
  query also requires its result 42. Other statuses and missing evidence fail.
  The checker also accepts the original hosted artifact with status 134.
- Mutation evidence: eight shell mutations are rejected by those behavior tests:
  removing either signal outcome, accepting arbitrary failures, and removing
  each of the five data/diagnostic requirements. Local logs live under
  `build/ci-diagnosis/teardown-mutations/`; no Java production logic changed.
- Vision check: this repairs evidence for the embeddable engine's terminal
  lifecycle without changing results, persisted data, defaults or hot-path work.
- Lesson: [separate the observed failure from its termination mechanism](../LESSONS.md).

## Local verification

- The regression suite passes; all eight shell mutations are killed. Bash syntax,
  ShellCheck and actionlint pass. The original hosted artifact is rejected by
  the old status predicate and accepted by the corrected checker.
- The available JDK is Oracle GraalVM 25.0.3, rather than CI's pinned 25i5.
  `SIRIX_SMOKE_TEST_TEARDOWN_MUTATION=1 tests/native/run-smoke.sh all` builds
  core and passes both normal C cycles (42, shutdown zero, teardown zero).
  Its omission control hangs with snapshot append laggards and exits 137,
  but emits the older `PlatformThreads.waitForTearDown` / `laggard isolateThread`
  diagnostics, so the existing 25i5 diagnostic contract rejects it. This
  local toolchain cannot verify that diagnostic contract by native execution.
- `tests/native/run-smoke.sh query` passes both normal C cycles on 25.0.3:
  core and JSONiq answers are 42, no JVM is loaded or spawned, snapshot shutdown
  returns zero and isolate teardown returns zero. The same loader/exec and
  environment checks passed for core before its omission control.
- Local evidence is under `build/ci-diagnosis/`; a fresh full 25i5 native smoke
  run remains for the outer CI executor.
