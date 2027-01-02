# Bug: a lookup by path or name gave a member that the scan does not see

- Fix / issue: the commit that adds this file
  ([QRY-940](../../spec/QRY-query-execution.md#qry-940--an-index-gives-what-the-scan-gives)).
- Symptom: over `[{"a":1,"b":3,"a":2},{"a":4,"b":5},{"b":6}]`, `D[].a` gave `1 4` without an index and `1 2 4` with a
  PATH or NAME index, `count(D[].a)` 2 and 3, `sum(D[].a)` 5 and 7.
- Trigger: an object that has a name twice. JSON permits it, and the store keeps both members.
- Root cause: an index holds nodes by path or name, and both members have the same. That the first one hides the
  second one is a relation between two postings, which the lookup did not look at.
- Why tests missed it: the property test of the routes stores documents from a map, which cannot hold a name twice. The
  difference was known and written into the specification as permitted, because the only repair in sight was a walk over
  the members in front of each result.
- Fix: no walk. All members of one name and path are in the answer, so a repeated name shows as two results with one
  parent. The parent is read with the node, and if the parents ascend, nothing else is done. If they do not, they are
  sorted, and only if two are equal the members in front are looked at.
- Work: no further move of the cursor, page read or allocation. The instructions for the parent are more than paid
  for by work that was done twice: the cursor read the slot and its kind again to recognize an overflow record, and
  an item read its value through the proxy for other threads. The table is in
  [REPEATED_NAMES.md](../REPEATED_NAMES.md#why-each-lookup-must-not-find-out-by-itself).
- Repaired since then by a flag in the path summary: a repeated name in front of the last one, and scans of columns
  ([REPEATED_NAMES.md](../REPEATED_NAMES.md#the-flag-in-the-path-summary)).
- Regression test: `RepeatedNamesPropertyTest` (its model keeps members in a list) fails on its first document without
  the repair, `RepeatedNamesTest` in 20 of 25 cases.
- Lesson: a test model must hold every document that the store accepts
  ([lesson](../lessons.d/path-and-name-lookups-give-a-hidden-member.md)).
