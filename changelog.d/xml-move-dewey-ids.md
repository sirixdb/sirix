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
- **A DeweyID that is too long fails in the edit that needs it, not at the commit.** On a resource that
  stores DeweyIDs, an insert, a copy, an import or a move whose DeweyID did not fit into a page returned
  normally, and the later commit failed and lost the whole transaction. About 1,000 levels of nesting
  or about 4,000 inserts or moves to one place reach that length. Such an edit now throws
  `SirixUsageException` and asks for a rollback. The limit is 1,021 bytes on XML resources and 893 on
  JSON resources; on JSON, DeweyIDs of 894 to 1,021 bytes that some values could store before are
  refused now.
- **A refused move leaves the cursor where it was.** A move below the moved node itself was refused, but
  left the cursor on that node, so a caller that went on after the exception edited the wrong place. A
  move to the right of the document root failed half-way and cost the transaction, and on JSON a move
  to its left put the node below the root. Both are refused before anything changes
  ([JAPI-306](spec/JAPI-java-api.md#japi-306--a-refused-move-changes-nothing)).
- **Many edits of the same nodes work in `KEEP_OPEN_ASYNC_FLUSH`.** After about 256 KiB of changes to one
  page, a write transaction in that mode failed with an `IndexOutOfBoundsException` when its cursor came
  to a record that had not fitted into the page, on XML and JSON, with and without DeweyIDs
  ([TXN-701](spec/TXN-transactions-durability.md#txn-701--async-flush-semantics)).
