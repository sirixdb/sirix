---
section: Fixed
---
- **A commit without a message has none (VER-207).** It showed the message of the revision it started
  from: a resource created with the message `first` and changed twice without one listed `first` three
  times. The same happened after a revert, after a truncate, to an explicit commit after automatic
  ones, and to the retry of a failed commit. Automatic commits keep their label `autoCommit`.
  Revisions that exist keep the message stored with them, because no commit rewrites data; a copied
  message in an old history cannot be told from one that was given twice.
