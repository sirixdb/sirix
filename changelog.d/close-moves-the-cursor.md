---
section: Fixed
---
- **Closing a session no longer fails with an "unreadable page" when the writer's thread moves its cursor meanwhile.** No page was damaged. A close that
  discards changes no longer prepares the transaction for further ones
  ([TXN-506](spec/TXN-transactions-durability.md#txn-506--a-close-waits-for-the-change-in-progress)).
