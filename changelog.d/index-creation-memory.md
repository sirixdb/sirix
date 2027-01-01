---
section: Fixed
---
- **Creating an index no longer runs out of off-heap memory
  ([TXN-711](spec/TXN-transactions-durability.md#txn-711--creating-an-index-needs-bounded-memory)).** A new PATH, CAS
  or NAME index kept every leaf in the pool until the last one was built, a valid-time index every page it changed. A
  CAS index over 200,000 records now needs at most 52 MiB of a pool of 64 MiB, for JSON and for XML.
