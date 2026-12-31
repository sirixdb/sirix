---
section: Fixed
---
- **A bulk JSON load is published whole or not at all.** On a transaction that commits after a number of
  nodes or a time, `ParallelBulkJsonImporter` failed and both bulk loaders published partial
  documents. The load now ends before such a commit, and a failed load leaves the transaction
  rollback-only ([TXN-309](spec/TXN-transactions-durability.md#txn-309--compound-mutation-boundary)).
