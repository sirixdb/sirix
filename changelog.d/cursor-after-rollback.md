---
section: Fixed
---
- **After a rollback the cursor stands on a node that exists.** `rollback()` keeps the node if the restored revision has
  it and goes to the document node otherwise, for XML and JSON, also after a commit or an automatic commit that failed.
  Before, the cursor could stay on a discarded node, and a load from there could run without an end or store nodes below
  a missing parent. Inserting a subtree with the cursor on no node fails at once
  with an `IllegalStateException` (TXN-401).
