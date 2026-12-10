# Bug: dashboard compatibility checks shared the renderer's oracle

- Fix / issue: nightly dashboard label review, findings R1–R3.
- Symptom: an anchor or full-name formatting regression could pass the new compatibility checks;
  the same change also shortened regression issue text outside the requested dashboard scope.
- Trigger: change the full-name formatter or anchor slug while rendering the long fixed-parameter
  benchmark fixture. Both rendering and the old expected value would change together.
- Root cause: compatibility expectations reused production formatting helpers instead of the
  pre-change output contract. Presentation scope also spread from the dashboard into issue creation,
  and label generation repeated package normalization already owned by ledger ingestion.
- Why tests missed it: the anchor and table-tooltip checks derived expected values from the helpers
  under test; issue tests were rewritten to accept the extra scope.
- Regression test: `DashboardLabelTest.test_anchors_and_data_keep_the_identity_the_label_does_not_replace`
  pins both FULL and SLIDING_SNAPSHOT anchors; the changes-table test uses the independent long-name
  fixture. Restored issue tests require the existing full-parameter title. Run from
  `bundles/sirix-query/bench/nightly` with
  `python3 -B -m unittest test_nightly_analysis test_nightly_dashboard test_nightly_issues`.
  The oracle correction changes tests only: the renderer already emits these names and anchors,
  so a failing-before runtime reproduction is not applicable to R3.
- Lesson: pin compatibility output independently and keep presentation changes at the requested
  consumer; see [LESSONS.md](../LESSONS.md).
