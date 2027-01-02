---
section: Fixed
---
- A transaction that creates a projection index and then changes records can commit, whatever the size of the values.
  Before, the commit failed when a column of a changed row group needed more than 512 bytes.
