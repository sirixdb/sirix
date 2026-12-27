---
kind: row
---
| Query code guessed who owns a reader: some paths dropped the document they had opened, others closed the shared resource session or, through a document's `close`, the shared readers of other threads. | Write the owner down before fixing a leak. Never put `Database.beginResourceSession` in try-with-resources in code that only borrows it. Release a document nobody returns with `ThreadSafeJsonReadOnlyTrx.releaseOwner`. Test with a second thread holding readers, and count after several calls for success, refusal and exception. | [query reader ownership](postmortems/2026-12-24-query-reader-ownership.md), `ReaderOwnershipTest`, `RoutedReaderOwnershipTest`, `ReaderOwnershipFailureTest` |
