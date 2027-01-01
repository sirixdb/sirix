---
section: Fixed
---
- **Scans after a scan.** In a resource without path statistics, a count, sum or group could miss records, without an
  error, after an earlier query in the same process had compared the same field with a number: the earlier scan did
  not remember pages that its own condition ruled out
  ([QRY-209](spec/QRY-query-execution.md#qry-209--the-pages-a-scan-leaves-out-belong-to-one-revision)).
