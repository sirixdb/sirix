---
section: Fixed
---
- **XML PATH and CAS indexes follow descendants after a rename.** Renaming an element into an existing
  path or splitting a shared path class now moves the affected descendant postings to their new classes,
  including attributes, namespaces, processing instructions, and inherited text and comment paths
  ([TXN-911](spec/TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write)).
