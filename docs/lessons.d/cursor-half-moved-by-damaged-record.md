---
kind: row
---
| A cursor whose move threw on a damaged record kept its key but answered with the links of no node: the parser had already written into the one reusable object that the old and the new record share. | When an operation reuses the object it may have to return to, do everything that can fail before the first write to that object, or restore the object. Test a failed operation by comparing every value a caller can read before and after it, not the key alone. | [Half moved cursor](postmortems/2026-12-28-cursor-half-moved-by-damaged-record.md), `CursorPageGuardTest` |
