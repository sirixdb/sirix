---
section: Fixed
---
- **The hashed diff no longer misses a reorder or a change below a moved or renamed XML element**
  (resources created with `HashType.ROLLING`; hashing is off by default) — a JSON string, number,
  boolean or null moved inside its array away from both ends, and an XML text, comment or
  processing instruction moved among its siblings, changed no node hash, so `DiffOptimized.HASHED`,
  `jn:diff`, the XML diff function and every other reader that compares hashes saw two different
  revisions as equal. An XML move or `setName` of an element also dropped its children's part of
  the hash, so a later text change below it could vanish from the ancestor hashes. Every node's own
  hash now covers its left sibling key and none covers the right one, and XML moves and renames
  replace own hashes while keeping the children's part
  ([TXN-909, TXN-910](spec/TXN-transactions-durability.md#txn-909--what-a-nodes-hash-covers)).
  **Breaking for existing ROLLING resources:** stored hash values change and there is no
  migration; a resource written before this change holds old values until its nodes are rewritten,
  so re-import it. A node's hash, as `sdb:hash` returns it, no longer changes when a record is
  inserted or appended directly behind the node; it changes when one is inserted directly before
  it.
