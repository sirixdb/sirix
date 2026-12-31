---
section: Fixed
---
- **`truncateTo` of a `MEMORY_MAPPED` resource on Windows is refused before anything changes.**
  Windows does not shorten a file while it is mapped. The call found that out only after it had
  published a new incarnation id and the older revision, and failed halfway. It now throws
  `UnsupportedOperationException` at once and leaves the files, the history and the writer's pending
  changes as they are. Use `FILE_CHANNEL` for a resource that must be truncated there
  ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate),
  [write-up](docs/postmortems/2026-12-truncate-under-open-readers.md)).
