---
section: Fixed
---
- **An old revision survives a failed force at the close.** Closing a resource writes out what no
  commit has written out yet. If the device refused that, only the log said so, and the next writer
  relied on revision records that the device did not have: a power failure after 17 more commits could
  make an old revision unreadable. The next writer now recovers and writes those records again
  ([TXN-705](spec/TXN-transactions-durability.md#txn-705--unknown-durability-outcome-and-no-fsync-retry)).
