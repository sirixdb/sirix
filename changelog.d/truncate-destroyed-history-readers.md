---
section: Fixed
---
- **A path summary no longer comes from a history that was truncated away.** A resource opened
  with existing history kept idle readers for `openPathSummary`. They held revisions nobody could release,
  and served them again once later commits had reused the revision number. The session opens the
  requested revision directly now. A refused truncation, an unsupported backend included, also no
  longer drops the index maintenance of the writer's pending changes, and the history list no longer
  caches an entry of a revision that was truncated while the entry was loaded
  ([write-up](docs/postmortems/2026-12-truncate-under-open-readers.md)).
