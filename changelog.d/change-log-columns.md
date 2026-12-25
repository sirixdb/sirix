---
section: Changed
---
- **The projection change log is stored as columns.** Change slabs keep one packed lane per column
  and an unchanged cell once, and the flags of records whose cells cannot be reproduced from the
  projection share one block per 1,024 record keys. Leaves of the log hold about 16 KiB, or 32 KiB
  of a single slab. A read of the log loads older fragments of a leaf only if the newest one does not
  hold the slot. The change log has format 5; a change log of format 4 is refused.
