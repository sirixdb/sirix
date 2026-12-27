---
section: Fixed
---
- **`jn:diff` no longer leaves a read transaction open per call.** Each call, on the stored-diff and
  the computed route and when it failed on a revision the resource does not have, kept one read
  transaction and one storage reader open on the resource session until the session closed. It now
  closes every transaction it opens and nothing else
  ([write-up](docs/postmortems/2026-12-24-jn-diff-open-reader.md), #1650).
