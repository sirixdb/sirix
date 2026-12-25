---
section: Changed
---
- **The projection change log is stored as columns.** Change slabs keep one packed lane per column
  and an unchanged cell once, and the flags of records whose cells cannot be reproduced from the
  projection share one block per 1,024 record keys. A commit no longer stores a neighbouring leaf of the
  log again in full if none of its slots changed, leaves of the log hold about 16 KiB, or 32 KiB of a single slab, and a read of the log
  loads older fragments of a leaf only if the newest one does not hold the slot. The change log has format 5; a change log
  of format 4 is refused.
