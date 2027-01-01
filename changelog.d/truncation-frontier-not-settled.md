---
section: Fixed
---
- **An interrupted `truncateTo` no longer leaves a resource that cannot be opened.** A process killed
  in a truncation and a power failure in the next commit, or two power failures of which one tore a
  write of the truncation, could leave no usable entry point into the file. The truncation now
  announces itself before its first write and makes both copies of the entry point good before it
  changes one ([TXN-404](spec/TXN-transactions-durability.md#txn-404--explicit-truncate)).
