---
section: Fixed
---
- **Bound the target scope of each mutation-analysis part.** Large changes use contiguous source and line ranges, target only the classes assigned to each part, and retain the complete module test selection. REST uses smaller parts because its HTTP tests cost more. The judge rejects missing or contradictory completion evidence. Part limits and overflow rules are defined by [CONV-207](spec/CONV-conventions.md#conv-207--a-mutation-analysis-divided-over-jobs).
