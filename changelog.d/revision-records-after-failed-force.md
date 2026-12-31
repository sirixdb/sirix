---
section: Fixed
---
- **Acknowledged revisions survive a power failure after a failed sync of the revision records.** The
  recovery that follows a failed sync now writes the records in question again instead of trusting
  what it reads from the operating system's cache
  ([TXN-705](spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)).
