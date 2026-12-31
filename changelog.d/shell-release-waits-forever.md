---
section: Fixed
---
- **Failed-query read cleanup is bounded.** `sirix-shell` names reads that outlast cleanup
  and returns the prompt while they retain their transactions. The wait, ownership and shutdown
  rules, including exceptions, are defined by
  [QRY-806](spec/QRY-query-execution.md#qry-806--the-release-of-a-failed-query-waits-a-bounded-time)
  ([write-up](docs/postmortems/2026-12-25-shell-release-waits-forever.md), #1636).
- **The shell command prints only results on standard output, and says what is wrong.** Logback's set-up
  notes are gone from standard output, a database that another process owns is reported with that reason,
  a missing value and an unknown parameter are named, and a terminal result is written in blocks instead
  of byte by byte, which takes JLine 4.2.0. Each query of a session has its own `current-dateTime()`
  ([write-up](docs/postmortems/2026-12-25-shell-hands-on-faults.md)).
