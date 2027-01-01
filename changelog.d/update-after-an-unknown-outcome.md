---
section: Fixed
---
- **An update after a commit with an unknown outcome.** A second JSON update in the same query context ends with the
  report of that commit (`CommitOutcomeUnknownException`) instead of a `NullPointerException`.
  `NodeTrx.hasUncommittedChanges` makes the same report, because nobody can say whether the changes are stored.
