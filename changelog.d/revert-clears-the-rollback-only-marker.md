---
section: Fixed
---
- **A revert now ends a transaction's rollback-only state, as a rollback already did (TXN-308).**
  An operation that fails after partially mutating transaction-owned state marks its writer
  rollback-only, and the writer then refuses every mutation and commit until a safe lineage is
  reconstructed. `rollback()` and `revertTo(r)` both reconstruct one — each closes the writer whose
  intent log holds the half-applied records and rebuilds the node hashing, the descendant-count and
  path-count maintenance, the node factory, the index listeners and the recorded update operations
  against a committed base — but only `rollback()` cleared the marker. `revertTo(r)` therefore
  returned normally, republished revision *r*'s records, and left a writer that refused all further
  work, with a rollback of an already emptied page transaction as the only escape. It now clears the
  marker once its reconstruction has completed; a revert that fails part-way still keeps the writer
  rollback-only
  ([TXN-308](spec/TXN-transactions-durability.md#txn-308--atomic-operation-guard),
  [TXN-403](spec/TXN-transactions-durability.md#txn-403--revert-appends-without-rewriting-history),
  [TXN-906](spec/TXN-transactions-durability.md#txn-906--rollback-crash-and-revert-carry-counts-with-their-records)).
