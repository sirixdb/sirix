---
section: Fixed
---
- **A timed commit after `truncateTo` no longer makes the resource unreadable.** Until its rollback or its close, the
  transaction that truncated refuses every change and every commit, and its timer passes without one. Before, a commit
  in between wrote a revision behind the removed ones, and the resource could not be opened again
  ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).
