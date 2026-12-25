---
kind: row
---
| A lookup that could not open its reader closed the session every other caller shared, because the failed open "may be half finished". It was: the storage engine left the page reader behind and lent a file channel again that an interrupt had closed. | Before removing a wide cleanup, find what it repairs, by failing the operation many times and then using the object again. Repair that where it is acquired, then narrow the cleanup to what the caller owns. A pool that lends channels must check that they are open, because an interrupted read closes them. | [failed lookup](postmortems/2026-12-24-failed-lookup-closes-session.md), `FailedLookupTest`, `FailedReaderOpenTest` |
