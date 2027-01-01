---
section: Fixed
---
- **A bulk load no longer damages the commit before it.** With `KEEP_OPEN_ASYNC_COMMIT`, a parallel bulk
  load that started while the previous commit was still synced wrote its long values over the pages of
  that commit ([TXN-703](spec/TXN-transactions-durability.md#txn-703--depth-one-async-commit-pipeline)).
