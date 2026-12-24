---
section: Fixed
---
- **Moving an XML subtree works on a resource that stores DeweyIDs, in every transaction.** After a
  commit, an automatic commit, a rollback or a `revertTo` in the same write transaction,
  `moveSubtreeToFirstChild`, `moveSubtreeToLeftSibling` and `moveSubtreeToRightSibling` failed with
  "Transaction is already closed!", or with a `NullPointerException` in a JVM that runs without
  assertions. The descendants were written through a storage engine writer the boundary had closed
  ([JAPI-305](spec/JAPI-java-api.md#japi-305--stored-deweyids-follow-the-document)).
- **A move gives attributes and namespaces the DeweyIDs of their place.** Below the moved element,
  attributes and namespaces of an element that follows an element without children got DeweyIDs out of
  document order or below the wrong node. On the moved element itself, every namespace after the first
  kept its old DeweyID. A resource written by an earlier version keeps the DeweyIDs it has; moving
  the subtree again renumbers it.
- **An insert or a move between two siblings no longer repeats a DeweyID.** Where removals had left
  room for exactly one division, the new node got the DeweyID of its left neighbour, on XML and JSON
  resources.
- **An automatic commit no longer splits an XML removal that merges two texts.** The removal of a node
  between two texts failed when the auto-commit threshold was reached inside it, or published a
  revision that could not be read
  ([TXN-309](spec/TXN-transactions-durability.md#txn-309--compound-mutation-boundary)).
