# Bug: grouping mixed numbers failed

- Fix / issue: the commit that adds this file.
- Symptom: `for $r in $doc[] let $k := $r.n group by $k return {"k": $k, "c": count($r)}` over `[{"n":1e21},{"n":0}]`
  failed with `BIDY0300: … rewrite the query or disable vectorization`.
- Trigger: a field holds integers and integral doubles from 2^53 on, a decimal that has the double of another number, or
  `-0.0`.
- Root cause: the groups of such numbers can depend on the order of the records, which a parallel scan does not keep.
  The scan raised an error because there was no other evaluation behind it when it was written. Later the interpreter
  was put there, for refusals of one class of exception, and this error was not one of them.
- Why tests missed it: two tests asserted the error.
- Repair: the scan declines and the interpreter answers.
- Regression test: `TypedGroupByDifferentialTest`.
- Lesson: a route that cannot answer declines ([lesson](../lessons.d/groups-of-mixed-numbers.md)).
