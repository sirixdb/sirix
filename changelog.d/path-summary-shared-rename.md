---
section: Fixed
---
- **A rename no longer corrupts the path summary when other records share the renamed path.**
  Renaming an attribute, a namespace or a processing instruction whose path other records shared
  gave it its element's path class, so a path index listed it under the element and a later removal
  of the element deleted a path class still in use; the next insert below another element with that
  path failed with a `ClassCastException`, also after a commit and reopen. A rename of a shared
  element also misplaced the paths of its deeper descendants. Every rename that splits or merges
  path classes now re-attributes the renamed subtree as a move does
  ([write-up](docs/postmortems/path-summary-shared-rename.md), #1647,
  [TXN-911](spec/TXN-transactions-durability.md#txn-911--path-summary-consistency-after-every-write)).
