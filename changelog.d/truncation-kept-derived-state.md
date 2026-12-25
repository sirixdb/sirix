---
section: Fixed
---
- **A revision committed after a truncation is no longer read with the removed revision's state.** The
  next commit after `truncateTo` gets the number of a removed revision. Until the process ended, its
  path summary could list the removed paths, new member and element names could read as empty, and
  queries could return the removed revision's result. Stored data was never wrong
  ([write-up](docs/postmortems/truncation-kept-derived-state.md),
  [TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).
