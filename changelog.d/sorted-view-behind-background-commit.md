---
section: Fixed
---
- A transaction with `KEEP_OPEN_ASYNC_COMMIT` can move records below a projection index with a sorted view while its last
  commit is still on its way. The move failed with "Revision must not be bigger than N", and the changes since that commit
  had to be rolled back.
