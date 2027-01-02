---
section: Fixed
---
- **Closing a resource session while another thread still writes through it no longer damages committed
  data.** The close freed memory that the writer went on writing to. If that memory had been given to
  another transaction meanwhile, of any database in the same process, a commit there could store a wrong
  value or a page that cannot be read, sometimes without an error. The released 1.0.0-beta7 has the same
  gap. It needs a session, database or process shutdown that runs beside a change; programs that let
  their writer finish first were never at risk. A close now waits for the change in progress, for 5
  seconds at most (`-Dsirix.notifications.closeTimeoutMillis`), and then fails without closing anything;
  call it again after a long import or commit. The writer's next change fails with `IllegalStateException`
  and writes nothing. Closing a transaction from inside its own `runLocked` or atomic operation is refused
  for every writer now ([write-up](docs/postmortems/session-close-beside-a-writer.md)).
