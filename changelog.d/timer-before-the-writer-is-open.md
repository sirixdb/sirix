---
section: Fixed
---
- **A writer with a short commit timer can always be opened.** If the time ran out during `beginNodeTrx`, the call failed with "duplicate ID" or
  "Transaction is already closed". The timer starts when the writer is open
  ([TXN-105](spec/TXN-transactions-durability.md#txn-105--waiting-for-the-writer-permit)).
