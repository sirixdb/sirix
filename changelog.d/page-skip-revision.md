---
section: Fixed
---
- **Queries on resources without a path summary no longer miss rows after a commit.** A scan
  remembers on which pages a field occurs. It used that knowledge for every revision with the same
  number of pages, so rows were missed when a commit had added the field to an existing page. It is
  now used for the revision it was learned from only; the first scan of another revision reads all
  pages again ([write-up](docs/postmortems/2026-12-state-kept-by-revision-number.md)).
