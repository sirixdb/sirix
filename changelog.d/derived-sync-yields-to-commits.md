---
section: Fixed
---
- **The background maintenance of derived indexes keeps its syncs out of commits.** Before it makes a
  derived index durable, the maintainer waits for the commits of the same database that are in
  progress, and for no later one. Commits do not wait for it. A derived index can lag its source
  slightly longer under back-to-back commits; the maintainer does not wait once 8 revisions are
  pending, nor while a query, a backup, a truncation or a removal waits for it
  ([TXN-617](spec/TXN-transactions-durability.md#txn-617--derived-maintenance-yields-to-commits-in-progress),
  [write-up](docs/postmortems/2026-12-derived-sync-meets-commit-sync.md)).
