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
  so re-import it. Comment own hashes now use raw value bytes without a length prefix, changing
  their hash values while avoiding String allocation and re-encoding. In both models, inserting a sibling
  directly before a node changes its hash. Appending a sibling after it leaves its hash intact.
  XML insertions, removals and imports now update relinked records and their ancestors through
  the document root, including the neighbour that survives a text merge. An XML attribute or processing instruction that is
  renamed and renamed back now has the hash it had before: `setName` stored no namespace key for a
  name without a namespace where the creation stores the key of the empty URI, so the same document
  could hold two different hashes depending on how it was edited.
