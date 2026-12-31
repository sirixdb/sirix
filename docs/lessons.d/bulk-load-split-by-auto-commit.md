---
kind: row
---
| The bulk loaders kept the transaction's page writer in a field and counted their nodes like single insertions. The automatic commit replaced that writer in the middle of the load and published an unfinished document. | An operation that keeps a writer, or leaves the tree unfinished, across several counted mutations opens a publication scope, and marks the transaction rollback-only when it fails. Test each bulk operation in every `AfterCommitState`, with a node limit and with a timer. | [A bulk load split by an automatic commit](postmortems/2026-12-bulk-load-split-by-auto-commit.md), `ParallelBulkImportAutoCommitTest` |
