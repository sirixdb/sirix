---
section: Fixed
---
- **After `truncateTo` a running process answers from the history that exists
  ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).** Counts, paths, index lookups and
  query results of a revision that took a removed number came from the removed one, or the query failed with
  `Corrupt page reference`. The same happened in a process that reopened a store which another one had truncated.
