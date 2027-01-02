---
section: Fixed
---
- A large transaction with a projection index no longer stores wrong descendant counts, hashes or links when it holds a
  value that the background flush cannot write ahead of the commit. The flush leaves the page of that value in memory,
  and an older copy of a record answered for the records on it.
