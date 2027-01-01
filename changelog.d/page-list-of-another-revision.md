---
section: Fixed
---
- **Queries of a newer revision no longer miss records after an older one was queried
  ([QRY-209](spec/QRY-query-execution.md#qry-209--the-pages-a-scan-leaves-out-belong-to-one-revision)).** The list of
  pages to visit was used across revisions. Resources without path statistics were affected.
