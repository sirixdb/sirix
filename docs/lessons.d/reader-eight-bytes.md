---
kind: row
---
| Two branches each kept the budget of bytes for a reader, or had no such budget yet. Joined, their fields made the object eight bytes larger than the budget, and the joined state was pushed without running that test. | Run the tasks with work budgets after every join, also one without conflicts: the size of an object is the sum of what both sides added, rounded up to eight. | [Reader eight bytes](postmortems/reader-eight-bytes.md), `ReaderStateAllocationBudgetTest` |
