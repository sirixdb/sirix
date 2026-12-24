---
section: Fixed
---
- **A history copy carries the last-revert revision.** `JsonResourceCopy` with
  `copyAllRevisionsUpToMostRecent` published no copied revision as a revert, so the copy answered
  history questions differently from its source. The copy of a commit that published a revert now
  publishes one too
  ([TXN-406](spec/TXN-transactions-durability.md#txn-406--a-history-copy-carries-the-last-revert-revision)).
