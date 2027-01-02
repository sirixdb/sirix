---
section: Fixed
---
- **A name index takes every member name.** `{"":1}` was refused with "local name cannot be null or empty" once a
  resource had a name index, and names that differ only in U+0000 at their end broke the index with "msdb of equal
  keys". Both have a key of their own now (FMT-305).
