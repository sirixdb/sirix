---
section: Fixed
---
- **A failed shell query no longer leaves its read transactions open.** `sirix-shell` closes every
  read transaction a failed query opened before it shows the next prompt. State kept for later
  queries stays open, and so do the read transactions of successful queries, as before
  ([write-up](docs/postmortems/shell-query-failure-recovery.md#follow-up-read-transactions-of-a-failed-query), #1430).
