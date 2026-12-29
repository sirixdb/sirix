# Bug: after a truncate a query was answered from the discarded revision

- Fix / issue: `NodeStorageEngineWriter.truncateStorageToUnderCommitLock`; found by the test over
  random histories of the joined 1.0 format, before any release. The fault is older than that format.
- Symptom: a grouped query over a projection returned the values of a revision that `truncateTo` had
  removed, once a new commit had taken its number.
- Trigger: query revision *n* through a projection, truncate to *n* - 1, commit other values as
  revision *n*, repeat the query in the same process.
- Root cause: `ProjectionIndexCatalog` keeps decoded projections by resource path and revision. A
  truncate dropped the pages and the path classes, which have the same key, and not the projections.
- Why tests missed it: tests of truncate read nodes and index entries, tests of projections do not
  truncate. No test did both in one process.
- Regression tests: `ProjectionAfterTruncateTest` for the query and `ProjectionReissuedRevisionTest` for
  the catalogue; without the change both return 20 instead of 300.
- Lesson: see the fragment `projection-cache-after-truncate.md` in
  [lessons.d](../lessons.d/README.md).
