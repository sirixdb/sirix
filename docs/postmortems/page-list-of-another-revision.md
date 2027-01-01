# Bug: a scan left out pages by the list of another revision

- Fix / issue: round 3 of the fault repairs for 1.0;
  [QRY-209](../../spec/QRY-query-execution.md#qry-209--the-pages-a-scan-leaves-out-belong-to-one-revision)
- Symptom: Counts, sums and groups of a newer revision lacked records, once an older revision had been queried by the
  same field in the same process. For 1,500 records of which one has the field `d`, and a second one appended:
  `count(for $r in D[] where $r.d eq 'x' return $r)` gave 1, not 2, and the sum over the same records 0, not 900.
- Trigger: A resource without path statistics (the default of a resource made through the core API; the query store
  makes them with statistics). Query one revision by a field, change a record so that the field is on a page that did
  not have it, without a new page, and query the new revision by the same field.
- Root cause: `PageSkipRegistry` keeps the pages on which a scan found its field. It was bound to the resource and to
  the number of pages, on the assumption that every change of the content changes that number. A record that is
  appended to the last page, or changed in place, does not.
- Why tests missed it: The tests of the list compared it for one revision, or after so many inserts that there were new
  pages. Every comparison with the interpreter opened a new store with path statistics, where the list is not used.
- Regression test: `WhereConditionTest.theNextRevisionIsScannedByItsOwnPages`, for the four versioning types; without
  the repair it gives 1 and 0. `PageSkipRegistryTest` has the rule itself.
- Lesson: see [LESSONS](../LESSONS.md): what is remembered about a revision has the revision in its key.

## Choice

The list is bound to the number of the revision and the incarnation of the resource, which a truncation changes. The
commit time, taken first, is no identity: a caller can choose it, so a revision after a truncation can have the
number and the time of a removed one ([state kept by revision number](2026-12-state-kept-by-revision-number.md)). After a commit, the first scan by each field
visits every page once more. A list that is carried over and corrected by the changed pages would save that scan; it
needs the changed pages of a commit at a place where the executor can see them, and is left out until a measurement asks
for it. A resource keeps 1,024 lists at most, and begins again when it has them.
