---
section: Changed
---
- **The implicit timezone is UTC.** `implicit-timezone()`, `current-dateTime()`, `current-date()` and `current-time()`
  and the functions that adjust to the implicit timezone took the timezone of the machine, while comparisons and indexes
  take a date or time without a timezone as one in UTC. All of them use UTC now.
