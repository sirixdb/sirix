# Bug: a transaction that commits by itself broke a bulk load

- Fix / issue: finding 7 of [the model-checking report](../model-checking/bug-report.md),
  [TXN-309](../../spec/TXN-transactions-durability.md#txn-309--compound-mutation-boundary).
- Symptom: `ParallelBulkJsonImporter` failed with "Transaction is already closed!" on a transaction with a node limit, in the modes
  `KEEP_OPEN` and `KEEP_OPEN_ASYNC_COMMIT`. A revision with a part of the load was already published.
- Trigger: the load reaches the node limit, or the timer of the transaction fires.
- Root cause: the loader reports its nodes to the counter that also decides about the automatic commit. That
  commit replaces the page writer of the transaction. The loader keeps the page writer it
  started with, and the document it is building has open containers until its end. A loader is one mutation, and
  nothing told the transaction so.
- Why tests missed it: the loaders were tested with `KEEP_OPEN_ASYNC_FLUSH`, the mode that the
  documentation recommends, which writes pages and publishes nothing.
- Regression test: `ParallelBulkImportAutoCommitTest`, both loaders, node limit and timer, each mode: the load is
  published whole or not at all.
- Siblings: the sequential loader had no stale writer but published partial documents in the same way. After a failure of either
  loader the transaction accepted a commit of the part that was loaded; it is now
  rollback-only, as after a failed subtree insertion.
- Lesson: see [LESSONS.md](../LESSONS.md): an operation that keeps a writer across many mutations declares its scope.
