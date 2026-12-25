---
section: Fixed
---
- **A query with a condition on a field no longer misses records added by a later commit.** After a
  first query, later ones in the same process read only the pages that had held the field, also when a
  commit had since added it to another page. Counts, aggregates and groups could be too small. Stored
  data was never wrong ([write-up](docs/postmortems/page-skip-bitmap-across-revisions.md),
  [QRY-403](spec/QRY-query-execution.md#qry-403--result-and-plan-caches)).
