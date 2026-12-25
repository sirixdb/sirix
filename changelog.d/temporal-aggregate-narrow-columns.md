---
section: Changed
---
- **Temporal aggregates are stored in narrow columns.** Parts, group heads and keys of a temporal aggregate index use as many bits as their numbers need instead of eight bytes each. Answers are the same, including exact 128-bit sums. The aggregate format is 6 and the change-log format is 5. Aggregates and change logs written before are refused; reload stores that declare temporal aggregates.
