---
section: Fixed
---
- **Removing or replacing a large subtree no longer runs out of off-heap memory
  ([TXN-710](spec/TXN-transactions-durability.md#txn-710--a-removal-needs-bounded-memory)).** The removal kept every
  page it changed, and every changed index leaf, until the commit. A subtree of 300,000 records with PATH, CAS and
  NAME indexes now needs at most 52 MiB of a pool of 64 MiB.
