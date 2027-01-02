---
section: Fixed
---
- **The change file of a bulk import names the imported document** — a bulk import into an empty JSON
  document that already had a commit wrote a change file without an operation, so `getUpdateOperations`
  and served diffs said that nothing had changed
  ([write-up](docs/postmortems/bulk-import-change-file.md)).
