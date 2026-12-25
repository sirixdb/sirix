---
section: Added
---
- **Queries can change or delete JSON records for a part of their valid time.** `jn:update-valid-time-portion($records, $from, $to, $patch)` and `jn:delete-valid-time-portion($records, $from, $to)` split the records at the ends of the range, commit one revision and return which record became which pieces. A record that was changed after the query read it is refused instead of overwritten, over REST with status 412. At the instant of a split `jn:valid-at` returns both neighbours; use `jn:open-bitemporal` for exactly one. The read-only MCP query tool and a REST result window refuse both functions.
