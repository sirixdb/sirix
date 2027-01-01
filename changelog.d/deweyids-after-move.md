---
section: Fixed
---
- **XML moves with DeweyIDs.** A move after a commit with the same writer threw a `NullPointerException`, and a moved
  subtree with attributes, namespaces or several children could get IDs that were not in document order (TXN-921).
