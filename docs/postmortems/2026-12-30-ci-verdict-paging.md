# Bug: verdict evidence fetch fails after repeated job attempts

- Fix / issue: CONV-502, [run 52713275636](https://github.com/sirixdb/sirix/actions/runs/52713275636).
- Symptom: the verdict failed with HTTP 502 before evaluating otherwise green jobs.
- Trigger: successive partial reruns increased the all-attempt job count to 222. The fourth and
  fifth verdict attempts failed after approximately 11 and 20 seconds requesting 100 jobs per page.
- Root cause: evidence acquisition used a single paginated CLI invocation without retrying transient
  failures or checking that the collected records matched the advertised count.
- Why tests missed it: verdict fixtures supplied already acquired records and did not exercise the API.
  The workflow wiring assertion also accepted a fetch flag in dead shell text, so it could not
  establish that the verdict actually requested evidence.
- Regression: `test_ci_jobs_fetch.py` models 222 records, transient first and later page failures,
  exhausted retries, permanent errors, rate limits, timeouts and incomplete or changing counts.
  Run `python3 -B -m unittest discover -s .github/scripts/tests -p test_ci_jobs_fetch.py`.
  `RetryEvidenceTest.test_workflow_fetches_all_attempts_for_this_run` executes the verdict step
  with a controlled CLI boundary and checks received arguments with mutation blocking enabled,
  disabled and unset; leaving the fetch option in an unused array must fail.
- Lesson: fetch bounded pages, retry transient failures at the page boundary and reconcile the reported
  count before judging evidence ([LESSONS.md](../LESSONS.md)).
  Check workflow wiring at the executed command boundary rather than searching shell text.
