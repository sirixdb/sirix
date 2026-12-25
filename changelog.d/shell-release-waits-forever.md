---
section: Fixed
---
- **A failed shell query always gives the prompt back.** After a failure `sirix-shell` waits at most two
  seconds for reads that are still running. If one does not end, the shell names it (`Still running:
  look-ahead read of revision 6 of resource 'r'`) and goes on; the read keeps its transactions, which are
  closed when it ends. If it still runs when the shell ends, the shell names it again and exits with a
  failure status without closing the stores
  ([write-up](docs/postmortems/2026-12-25-shell-release-waits-forever.md), #1636).
- **The shell command prints only results on standard output, and says what is wrong.** Logback's set-up
  notes are gone from standard output, a database that another process owns is reported with that reason,
  a missing value and an unknown parameter are named, and a terminal result is written in blocks instead
  of byte by byte, which takes JLine 4.2.0. Each query of a session has its own `current-dateTime()`
  ([write-up](docs/postmortems/2026-12-25-shell-hands-on-faults.md)).
