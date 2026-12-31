---
section: Fixed
---
- **An acknowledged revision is no longer taken back after the common pool failed to start a thread.** With
  `KEEP_OPEN_ASYNC_COMMIT` a revision could be hardened twice, by its writer and by a thread of the pool. The
  slower of the two then published it over a revision that another writer had committed since, and the
  next commit overwrote that one ([write-up](docs/postmortems/2026-12-revision-hardened-twice.md)).
