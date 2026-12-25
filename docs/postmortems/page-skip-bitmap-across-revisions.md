# Bug: a scan skipped the pages a later commit had filled

- Fix / issue: this change, found while attacking
  [#1687](https://github.com/sirixdb/sirix/pull/1687); requirement
  [QRY-403](../../spec/QRY-query-execution.md#qry-403--result-and-plan-caches).
- Symptom: a query with a condition on a field returned too few records after a commit, without an error.
  `count(for $r in jn:doc(…)[] where $r.b gt 1 return $r)` answered 1 instead of 2, and the grouping form
  lost a group. Stored data was right. The answers became right again when the process restarted.
- Trigger: in one process, scan an array for a field that only some pages hold; commit a record with that
  field to a page that had none, without filling the page; run the query again. No truncation is needed.
- Root cause: the first scan leaves a bitmap of the pages that hold the field, and later scans read only
  those pages. The bitmap was taken as valid while the resource had the same number of pages. A commit
  that adds to an existing page leaves that number as it was, so the count does not identify a revision.
  Queries on older revisions had the same fault in the other direction.
- Why tests missed it: the tests of the registry checked that another page count is refused, which is the
  rule the code had chosen, not the one QRY-403 states. The tests of the scans never commit between two
  queries.
- Regression test: `PageSkipRevisionPropertyTest` compares every revision of random histories (append,
  prepend, remove, truncate; with and without a path summary) with a plain list. The histories fail before
  the fix with 1 instead of 2 after a single append. Two examples check which bitmaps are kept.
- Fix: `PageSkipBitmaps` hands a scan the bitmaps of the incarnation and revision it reads and no
  others. The bitmaps of the newest revision scanned are kept. The first scan for a field after a
  commit therefore reads all pages once. Before, a commit that changed the page count switched the
  skipping off for that field until the process ended; now it is used again from the second scan on.
- Lesson: [row](../lessons.d/page-skip-bitmap-across-revisions.md) for `../LESSONS.md`.
