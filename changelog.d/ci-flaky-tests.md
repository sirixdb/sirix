---
section: Fixed
---
- **Query shell tests no longer collide on leftover databases, and Python mutation
  tooling no longer leaks an unclosed HTTP 404 into later stderr.** `MainTest` stores
  into names under its `@TempDir` instead of the fixed `script-session`, `shell-ci`
  and `shell-failure` directories in `build/sirix-data`. The DCO and Maven Central
  helpers close an `HTTPError` they catch, so a GC `ResourceWarning` cannot fail
  `test_doc_references`. A hang in `CacheSizeMetricsIntegrationTest` during
  BufferManager reinit now times out with a thread dump, and a partitioned
  `sirix-core` test task has a 30-minute timeout under the job's 35-minute limit.
