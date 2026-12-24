---
section: Changed
---
- **`truncateTo` refuses while an open reader holds a revision it would remove.** It used to remove
  the revision under the reader. It now fails at once with `SirixRevisionInUseException`, which names
  the blocking readers (kind, ID and revision), and changes nothing: files, history, incarnation id
  and the writer's pending changes stay as they are. Close the named readers and repeat the call.
  Readers of every session and database handle of the process count, as do path summaries, a
  session's per-thread shared readers and the view of a running post-commit hook; until now a
  truncation waited for that hook. Documents that
  queries opened count too; they stay open until they or their store are closed. Readers at or below
  the target do not block it. A reader opened
  during a truncation either blocks it or fails like one of an unknown revision
  ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).
