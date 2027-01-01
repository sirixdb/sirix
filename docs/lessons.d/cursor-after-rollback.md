---
kind: row
---
| After `rollback()` the cursor stood on a node of the discarded revision, and a load from there ran without an end. | Read the answer of `moveTo`. Say where a cursor stands after every call that changes the revision, and test at that place, before any `moveTo`. | [cursor after a rollback](postmortems/2027-01-cursor-after-rollback.md), `RollbackCursorConformanceTest` |
