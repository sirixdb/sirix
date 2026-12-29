---
section: Fixed
---
- **A move that meets a damaged record leaves the cursor where it was.** A record in its generic form
  that ended early threw after the cursor's own record had been half overwritten: the cursor kept its
  old key but reported other neighbours and no parent
  ([write-up](docs/postmortems/2026-12-28-cursor-half-moved-by-damaged-record.md)).
