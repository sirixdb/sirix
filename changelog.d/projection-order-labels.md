---
section: Fixed
---
- **A projection index no longer limits where and how often records are inserted (FMT-310).** Commits
  failed with `projection structural-order spread exceeded 8 descents` after some dozens of batches
  inserted at the front of an indexed array, and with `labels are not strictly increasing` after moves
  to random places; a commit with moves could also store two rows of the projection in the wrong order
  without an error. Records and the containers around them can now be inserted and moved in any number,
  size and place, in JSON and XML. The stored format is unchanged. If an earlier build
  stored rows in the wrong order, even unrelated edits can carry that order into new revisions.
  Drop and recreate the affected projection. For revisions before the rebuild, read the document
  directly because the old projection remains unchanged.
