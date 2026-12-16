# Bug: the dashboard's changes table links to charts the page does not draw

- Fix / issue: found by the follow-up tests for the mutation survivors of the workload dashboard
  (https://github.com/sirixdb/sirix/pull/1567); fixed in the same change.
- Symptom: a row of "Detected changes" links to `#s-<series>`, and no element of the page has that id,
  so the link does nothing. The row itself and its commit range are right.
- Trigger: a change point in the CPU time of a benchmark in a group that limits its metrics, which with
  the shipped manifest is any of the storage components (allocation only). The published page had no
  detected change when this was found, so no reader had met it.
- Root cause: the changes table and the cards choose series by different rules. The table lists every
  shown series; a card draws only the metrics of its group, and the anchor of a series was emitted only
  together with its chart.
- Why tests missed it: the page tests asserted single links that happened to point at drawn charts, and
  checked a collapsed group with a history that had no change. Nothing asserted that every link within
  the page has a target.
- Regression test: `test_a_change_of_a_metric_the_group_does_not_draw_still_links_to_its_card` and
  `test_every_link_within_the_page_lands_on_an_element` in
  `bundles/sirix-query/bench/nightly/test_nightly_dashboard.py`
  (`python3 -B -m unittest test_nightly_dashboard` in that directory). Both failed with
  `nightly_dashboard.py` as it was (2 of 99 tests) and pass with the fix; the card now carries an anchor
  for each series it lists but does not draw.
- Lesson: when two parts of a page choose their rows by separate rules, test the page as a whole, that
  every link within it has a target. Recorded in
  [the lesson fragment](../lessons.d/dashboard-links-have-targets.md)
  (see the [fragment convention](../../changelog.d/README.md)).
