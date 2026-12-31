---
section: Fixed
---
- **A stored length that goes beyond its record is refused.** Each length and each number of entries
  of a record is compared with the bytes that remain of the record when a page is decoded, and a record page whose header names a
  wrong heap size is refused. Before, a wrong length ended in an unrelated error, or the value came back with
  bytes of the next record at its end (FMT-245, FMT-246).
