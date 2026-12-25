---
section: Fixed
---
- **A diff whose client has already left is no longer computed, and XML diffs no longer wait for each
  other.** A connection that closed while a diff request was being authenticated went unnoticed, so
  the comparison ran to its end. `xn:diff` held a process-wide lock
  ([write-up](docs/postmortems/2026-12-diff-request-left-before-its-worker.md)).
