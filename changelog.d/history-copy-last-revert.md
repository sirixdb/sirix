---
section: Fixed
---
- **A history copy carries the last-revert revision.** `JsonResourceCopy` with
  `copyAllRevisionsUpToMostRecent` published no copied revision as a revert, so the copy answered
  history questions differently from its source. The copy of a commit that published a revert now
  publishes one too, and a copy that starts after revision 1 lists the right revisions for a node
  whose older state a copied revert brings back, and none for a node removed by its first commit
  ([TXN-406](spec/TXN-transactions-durability.md#txn-406--a-history-copy-carries-the-last-revert-revision)).
