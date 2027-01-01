# Bug: a page that one query could rule out was missing for the next one

- Fix / issue: round 4 of the fault repairs for 1.0;
  [QRY-209](../../spec/QRY-query-execution.md#qry-209--the-pages-a-scan-leaves-out-belong-to-one-revision)
- Symptom: After `count(for $r in D[] where $r.a eq 0 and contains($r.b, 'x') return $r)` over `[{"a":5,"b":2}]`,
  `count(for $r in D[] where $r.a eq 5 return $r)` gave 0, not 1. A document with more pages lost the records of some
  of them. It stayed so for the revision until the process ended. Nothing reported an error.
- Trigger: A resource without path statistics (the default of a resource made through the core API). The first query
  that scans the revision by this field compares it with a number, has a second condition that the column route does
  not decide, and finds a page whose smallest and largest number rule out a match.
- Root cause: The scan writes down the pages on which it finds its field, for later scans. It left such a page before
  it wrote it down. So the list said "the field is not here" where only "no match is here" was true.
- Why tests missed it: The tests of the list use one query twice, or change the revision between two queries. Both
  give the same page list, wrong or not. `WhereConditionPropertyTest` runs eight random conditions on one store and
  found it, but only with a fitting pair: most of its runs pass.
- Regression test: `WhereConditionTest.aPageWithoutAMatchIsNotLeftOutLater`, for the four versioning types; without the
  repair the second count is too small.
- Lesson: [what a shared list says must not depend on the query that fills it](../lessons.d/page-list-without-pruned-pages.md).
