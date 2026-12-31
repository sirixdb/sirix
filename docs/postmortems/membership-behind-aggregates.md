# Bug: a membership test in front of an aggregate selected nothing

- Fix / issue: the commit that adds this file; found while the scans of the row form were built.
- Symptom: `sum(for $r in … where some $g in $r.tags[] satisfies $g eq "x" return $r.n)` answered 0, `avg`, `min`
  and `max` answered nothing, and `group by` behind the same test gave no rows. `count` of the same selection was
  right.
- Trigger: any document with an array of texts, without a projection index.
- Root cause: the executor has two loaders for the fields of a record, one for counts and one that also keeps the
  type of each value, for sums and groupings. Membership was added to the first only. In the second a tested array
  had no elements, so no record matched. The second also moved to the first child of an array and took it for the
  value of the field, from the time when a name and its value were two nodes: `group by` over `["a"]` counted under
  `"a"`, and `sum` over `[2]` added 2.
  Both loaders skipped an element that is no text, where the interpreter raises a type error.
- Why tests missed it: membership was compared with the interpreter for `count` alone, and a test described the
  flattened array as a known difference.
- Regression test: `MembershipBehindAggregatesTest`: 7 of the first 11 queries failed before.
  `GroupingAndMembershipPropertyTest` compares random documents and revisions with the interpreter for all
  versioning types.
- Follow-up: four cases of `ArrayContainsScopeDifferentialTest` and `ArrayContainsPredicateTest` expected a count
  over arrays with numbers, objects or arrays in front of a match, where the interpreter raises an error. They were
  not among the suites run for the first commit and failed after it. QRY-201 forbids a result where the interpreter
  raises an error, so the cases now use elements it can decide, or expect its error.
- Lesson: an operator that is added to one evaluator is compared in front of every kind of result
  ([lesson](../lessons.d/groupings-and-membership.md)).
- Mutants: the mutation lane cannot instrument `SirixVectorizedExecutor`, so 42 mutants of the changed places were made
  by hand and run against the tests of this class. 37 are killed. Five are not:
  - `requireDecided` in the pass for sparse keys: equivalent. That pass runs without a predicate, and only the
    membership test leaves a query undecided.
  - the resolution of a page's symbol table before its text dictionary is read: the page is then read slot by slot
    with the same answer. It only costs more, and no counter shows it.
  - the test for a dictionary entry that no symbol table reads: the resolution in front of it leaves no such entry.
  - two in the name of a path node that carries none: the path summary gives every node its name when it is read.
