---
section: Fixed
---
- **A failed `revertTo` leaves a transaction that says so.** It is rollback-only; a rollback or a close brings
  back a usable writer. Before, the next commit ended in an `AssertionError`
  ([TXN-403](spec/TXN-transactions-durability.md#txn-403--revert-appends-without-rewriting-history)).
