---
section: Fixed
---
- **Large imports no longer run out of off-heap memory
  ([TXN-709](spec/TXN-transactions-durability.md#txn-709--an-import-needs-bounded-memory)).** Storing the descendant
  counts, and for JSON the rolling hashes, after the last record kept every page of the import in memory. An import
  of 1,500,000 records now needs at most 132 MiB of a pool of 256 MiB, where it failed before.
