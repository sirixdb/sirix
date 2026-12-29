---
section: Fixed
---
- **A node has its own name after a truncate.** The names of a revision stayed in memory when
  `truncateTo` removed the revision, and the commit that took its number was answered with them: a
  member added after the truncation had no name, or the name of a removed one, until the process
  was restarted. The names are now dropped with the pages of the resource
  ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).
