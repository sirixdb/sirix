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
- Siblings: the sequential loader failed at its first automatic commit too (`NullPointerException`). The revision it left showed an
  empty document: a container gets the links to its children when it is closed. After a failure of either
  loader the transaction accepted a commit of the part that was loaded; it is now
  rollback-only, as after a failed subtree insertion.
- The first repair was not complete. It held the revisions of `KEEP_OPEN_ASYNC_COMMIT` back and put nothing in their place, so the load
  stayed in memory: with a frame budget of 1 GiB it ended with an `OutOfMemoryError` after 360 MiB of input. The load
  now writes its pages to the disk whenever the log reaches its limit (`BulkLoadMemoryBoundTest`), and a killed loader leaves the
  revision before the load (`BulkLoadCrashTest`).
- Lesson: see [LESSONS.md](../LESSONS.md): an operation that keeps a writer across many mutations declares its scope.
