# Bug: budget selection rejected a discovered parameterized fork

- Fix / issue: combined docs/CI validation, work-budget executable selection probe.
- Symptom: `python3 .github/scripts/work_budget_selection.py` stopped at
  `validTimeDisabledLookupCacheTest` with “No tests found for given includes”.
- Trigger: run the documented budget selectors with the probe's Gradle dry-run init script.
- Root cause: Gradle wrote a skipped discovery entry for the parameterized test to JUnit XML,
  but its no-matching-tests execution guard still rejected the fork. The probe consumes discovered
  classes, not executed test bodies, and already checks them against an independent inventory.
- Why tests missed it: the Python fixtures exercised inventory comparison without driving this
  real Gradle parameterized-only prerequisite.
- Regression test: the executable `work_budget_selection.py` command failed before the fix;
  repeat it with the no-matching guard disabled only in the dry-run init script. The independent
  missing-budget check remains mandatory, with its existing adversarial selector-removal test.
- Lesson: [distinguish discovery and execution guards](../lessons.d/work-budget-dry-run-discovery.md).

After enabling discovery, the independent inventory rejected two genuine omissions from the
published command: `HOTStoredRouteWorkTest` and `HOTFragmentMergeWorkTest`. Their packages lie
outside `io.sirix.budget.*` and the projection wildcard. Add those exact selectors to the documented
core command, keeping the inventory and bounds unchanged. The executable probe itself provides the
failing-before regression for both stages of this repair.
