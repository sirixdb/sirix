# Bug: artifact publication prevented retry recovery

- Fix / issue: CONV-502 and CONV-207 retry evidence publication.
- Symptom: a retry could compute current evidence but fail to upload it under an existing name.
- Trigger: first-attempt verdict or mutation evidence exists when the same producer retries; a
  full format-corpus rerun likewise encounters each platform's existing digest artifact.
- Root cause: stable artifact names were combined with the upload action's default rejection of
  existing names. Other uniquely named evidence uploads in the same workflows had the same defect.
- Why tests missed it: outcome resolution tests did not check effective upload inputs on retries.
- Regression: ArtifactRetryTest normalizes the workflow upload configuration, executes replacement
  semantics from the pinned action contract, checks stable and unique names using the executable
  mutation matrix, and verifies that replacing one producer preserves all siblings.
- Lesson: stable evidence names need producer-scoped replacement on retries; see
  [the lesson fragment](../lessons.d/ci-retry-artifact-replacement.md).

The external boundary model follows the
[pinned upload-artifact action contract](https://github.com/actions/upload-artifact/blob/ea165f8d65b6e75b540449e92b4886f43607fa02/action.yml).
No live upload or retry is part of this verification.

## Focused verification

The effective-upload regression failed against the starting workflow configuration. All 55 tests
in `test_ci_scope.py` passed with the replacement settings. Disabling replacement at each of the
ten changed upload sites was detected by the retry behaviour test, including the shared platform
upload. Logs are retained under `build/review-artifact-retries/` in this worktree. Live Actions
uploads and retries remain outside this review phase.
