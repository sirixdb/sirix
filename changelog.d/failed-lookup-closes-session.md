---
section: Changed
---
- **A lookup that fails no longer ends other people's work on the resource.** `jn:doc` or `xn:doc`
  with a revision that does not exist, or whose reader cannot be opened, raises the same error as
  before but leaves the shared resource session open. Readers of other threads read on, an open
  writer can still commit, and cached documents of other revisions stay usable. Until now such a
  query closed the session, which rolled the writer back. A failed write into a resource may still
  close its session ([write-up](docs/postmortems/2026-12-24-failed-lookup-closes-session.md)).
