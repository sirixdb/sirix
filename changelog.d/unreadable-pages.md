---
section: Fixed
---
- **A page that cannot be read is an error, not a missing record.** With a damaged length in front of an overflow page
  or an index leaf, a value or a whole index looked absent, and opening a path summary could run for ever. The read
  now fails with the error (FMT-248).
