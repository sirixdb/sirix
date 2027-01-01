# Bug: count(distinct-values()) ignored its condition

- Fix / issue: the commit that adds this file.
- Symptom: `count(distinct-values(for $r in $doc[] where $r.i lt 1 return $r.s))` gave the number of values of all
  records, without an error.
- Trigger: a scan of columns serves the query and the condition is one that a scan can evaluate.
- Root cause: the query engine replaces this call by a count of the distinct values of one field. The interface of that
  route has no argument for a condition, and the rewrite did not look whether the scan has one.
- Why tests missed it: the tests of this route have no condition; `count(for … group by $k return $k)`, which has the
  check, was tested with one.
- Repair: a call with a condition is left to the interpreter.
- Regression test: `ValueRoutesTest`; `ValueRoutesPropertyTest` found it.
- Lesson: a rewrite reads every annotation of what it replaces
  ([lesson](../lessons.d/distinct-values-condition.md)).
- Again on an open write transaction: another branch gave this query its own way around the check there, and a merge without
  a conflict joined the two. `LiveWriterArrayFieldRegressionTest` has the query with a condition now.
