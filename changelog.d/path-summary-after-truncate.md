---
section: Fixed
---
- **After a truncation the paths of a rewritten revision are its own.** Path summaries are kept in memory by revision
  number. `truncateTo` left those of the removed revisions, and the next commit took their numbers: in the same process
  the new revision answered with the paths of the removed one, for XML and JSON (TXN-404).
