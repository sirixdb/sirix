---
section: Fixed
---
- **A HOT index takes every value that fits a leaf page.** Inserting values of 8 to 64 KB could fail with
  "HOT published structural path is malformed", "could not construct an invariant-clean incremental
  frontier" or "a single value exceeds page capacity", although the value fits, and the transaction then
  had to be rolled back. The second of these also hit ordinary entries, for example a path index with
  about 500 keys close together and a few far from them. In other cases the insert succeeded and an index node stored a height that was
  too small, or, rarely, a lookup no longer found a key which was in the index. Values of up to 65,532
  bytes now go into every HOT index under a new key and in place of an older value, whatever else the
  index holds; a larger one is refused and changes nothing. The on-disk format, query results and the
  public API are the same. New spec requirement FMT-309 states the rule.
