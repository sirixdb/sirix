---
section: Fixed
---
- **Query shell tests no longer collide on leftover databases.** `MainTest` stores into names
  under its `@TempDir` instead of the fixed `script-session`, `shell-ci` and `shell-failure`
  directories in `build/sirix-data`
  ([write-up](docs/postmortems/2026-12-maintest-fixed-database-names.md)). The DCO and Maven
  Central helpers close an `HTTPError` they catch, so a GC `ResourceWarning` cannot fail
  `test_doc_references`
  ([existing write-up](docs/postmortems/2026-12-captured-output-and-stray-finalizers.md)).
  The sirix-core non-index hang's root cause is still unknown; this change only adds
  diagnostics: `CacheSizeMetricsIntegrationTest` times out with a thread dump, Linux x86
  `TestCore` caps `:sirix-core:test` at 27 minutes (cross-platform lanes at 50 minutes) so a
  hang fails the task instead of the 35-minute job cancelling with no failing test
  ([headroom](docs/CI_CORE_HEADROOM.md#test-task-timeouts-2026-12-30)).
