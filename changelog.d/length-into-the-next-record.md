---
section: Fixed
---
- **A stored length that goes beyond its record is refused.** Readers of records compare each length and each number
  of entries with the bytes that remain of the record before they allocate, and a record page whose header names a
  wrong heap size is refused. Before, a wrong length ended in an unrelated error, or the value came back with
  bytes of the next record at its end (FMT-245, FMT-246).
