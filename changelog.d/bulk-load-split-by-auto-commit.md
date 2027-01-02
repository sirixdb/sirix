---
section: Fixed
---
- **A bulk JSON load is published whole or not at all.** On a transaction that commits after a number of
  nodes or a time, both bulk loaders failed at the first automatic commit and left a revision
  with an empty document. The load now ends before such a commit, its memory stays bounded in every
  `AfterCommitState`, and a failed load leaves the transaction
  rollback-only ([TXN-309](spec/TXN-transactions-durability.md#txn-309--compound-mutation-boundary)).
