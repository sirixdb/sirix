---
section: Fixed
---
- **A commit that builds an index in bulk no longer waits forever when a thread of the common pool dies.** The parallel sort of the
  entries no longer depends on the threads that help it
  ([write-up](docs/postmortems/bulk-index-sort-without-a-thread.md)).
