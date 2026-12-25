---
section: Fixed
---
- **A read transaction that cannot be opened leaves nothing behind.** The failed attempt kept a page
  reader until the session closed. After a thread was interrupted while reading, the FILE_CHANNEL
  backend could hand its closed file channel to later readers, so that every further read of the
  session failed. The next read now gets an open channel. The same holds for a path summary that
  cannot be read, and for a MEMORY_MAPPED resource whose grown file cannot be mapped, after which
  the session could not be closed
  ([write-up](docs/postmortems/2026-12-24-failed-lookup-closes-session.md)).
