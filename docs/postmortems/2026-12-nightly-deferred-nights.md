# Bug: nightly benchmark nights lost to the reserved window, and a dashboard split by CPU class

- Fix / issue: branch `fm/sirix-nightly-dashboard-stage0`; requirements
  [CONV-303](../../spec/CONV-conventions.md#conv-303--results-ledger-and-conditions-record) and
  [CONV-304](../../spec/CONV-conventions.md#conv-304--nightly-trend-tier) (Window, Series, Run).
- Symptom: the dashboard at sirix.io/dashboard looked frozen. Two weekday nights, 2026-11-30 and
  2026-12-01, were measured in full (20 of 20 processes) and are missing from the ledger on
  `nightly-data`; the runs reported `success` with only a summary line saying publication was
  deferred. On the page, 140 of 210 charts ended on an earlier night and every one of the 138 judged
  series was `insufficient-history`, so no change could ever be reported soon.
- Trigger: GitHub started the 20:17 UTC cron 5 to 20 hours late (13.1 h on 2026-12-01). A run that
  ended between 04:00 and 17:30 Berlin on a weekday was refused by the window guard, as it should be,
  and its rows stayed only in the 30-day workflow artifact; the next run pulled the branch, which did
  not hold them. Separately, GitHub's pool handed out three CPU models in six nights, and every series
  was keyed by CPU class.
- Root cause: two assumptions in the design of 2026-11-26 did not hold. (1) The schedule was trusted
  to keep the job out of the window: CONV-304 required it, `test_nightly_window.py` modelled a 2-hour
  start delay, and the deferral path was therefore treated as an exception for a maintainer to repair
  by hand instead of a path the system completes itself. Nothing carried a deferred night forward.
  (2) CPU time was assumed to be robust on a shared machine and the CPU class to be stable, so the
  class was made part of every series key; allocation, which does not depend on the CPU model, was
  split with it. A third, latent defect: a run's night was the UTC date it started on, so a run 20
  hours late and the next evening's on-time run would both claim one night and the second would be
  refused.
- Why tests missed it: the window test asserted the schedule against a delay that was a guess
  (2 hours), not an observation, and no test followed a refused publication to the next run. The
  trend tests built every history on one conditions id, so the cost of a key that changes from night
  to night never appeared.
- Regression test: in `bundles/sirix-query/bench/nightly`,
  `python3 -B -m unittest test_nightly_publish.PendingNightTest test_nightly_window.NightTest test_nightly_window.WorkflowScheduleTest`
  and in `bundles/sirix-query/bench/common`, `python3 -B -m unittest test_bench_trend.PooledSeriesTest`.
  `test_a_deferred_night_is_present_in_the_next_published_ledger` and
  `test_the_two_lost_nights_join_the_recorded_history_by_appending_only` use the recorded ledger and
  the recorded artifacts of the two lost nights;
  `test_a_start_up_to_twenty_hours_late_publishes_nothing_inside_the_window_and_loses_nothing` models
  every day of three years with every observed delay. All of them fail on `main` (the run is in the
  pull request) and pass with the fix.
- Lesson: a guard that may refuse needs the path after the refusal built and tested, and a timing
  assumption about a hosted scheduler is an observation to record, not a constant to pick; see
  [LESSONS.md](../LESSONS.md) (see the [fragment convention](../../changelog.d/README.md)).
