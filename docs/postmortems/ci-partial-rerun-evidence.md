# Bug: partial reruns lost successful matrix siblings

- Fix / issue: CONV-502, individual matrix outcomes in the CI verdict.
- Symptom: rerunning a failed lane and its verdict could still fail the verdict because successful
  siblings were absent from the current attempt's jobs endpoint.
- Trigger: one core matrix lane fails in attempt one; only that lane and dependents rerun.
- Root cause: evidence acquisition was scoped to one attempt, and evidence loading treated any
  repeated check name as a duplicate rather than distinguishing attempts.
- Why tests missed it: fixtures described one execution, without retained sibling outcomes.
- Regression: RetryEvidenceTest exercises partial recovery, mixed siblings, paginated and unordered
  records, newer failure/cancellation/incompletion, missing records, duplicate evidence, wrong runs,
  and every matrix including dynamic mutation parts. The workflow now requests all attempts for
  the same run; the shared loader chooses the largest applicable attempt per check.
- Lesson: retain earlier sibling results only when that check has no newer record; never select
  the newest successful record instead of the newest record.

The contract is documented by [GitHub's rerun behavior](https://docs.github.com/en/actions/how-tos/manage-workflow-runs/re-run-workflows-and-jobs)
and [the workflow jobs API](https://docs.github.com/en/rest/actions/workflow-jobs#list-jobs-for-a-workflow-run).

## Focused verification

The partial-retry regression failed against the starting revision, then all 53 tests in
`test_ci_scope.py` passed. Four in-memory source mutations (prefer older attempts, trust incomplete
conclusions, accept duplicate evidence, accept another run) were detected by the retry behaviour
checks. Logs are retained under `build/review-reruns/` in this worktree. No live rerun was started.
