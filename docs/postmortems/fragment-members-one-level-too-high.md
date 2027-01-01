# Bug: members of a fragment stand one level too high

- Fix / issue: round 5 of the fault repairs for 1.0;
  [TXN-923](../../spec/TXN-transactions-durability.md#txn-923--where-the-members-of-a-fragment-without-its-root-stand)
- Symptom: `insertSubtreeAsRightSibling` of `{"b":{"a":7,"c":7},"d":7}` beside a member, with `SkipRootToken.YES`, stored
  `"b":{},"a":7,"c":7,"d":7`: the members of `b` stood one level too high, without an error. As left sibling, `{"a":[],"c":null}` came
  out as `"c":null,"a":[]`. The Gson loader refused `{"a":7,"c":7}`.
- Trigger: a fragment that holds a filled container or more than one member, beside another member, by each of the three loaders
  (Gson, Jackson, items of a query).
- Root cause: two states of one machine. A loader goes back to "first child" after the first inserted node, and did so for
  nameless values only, so each later member was again put beside the cursor. And the Gson loader alone took the parent of a plain member
  for the left neighbour of the next one, which was right when such a member was two nodes (name and value) and is wrong since
  they are one.
- Why tests missed it: the tests of skipped roots insert arrays, or objects as first and last child. Sibling inserts of objects
  had one member.
- Regression test: `SiblingFragmentTest` compares 300 random fragments for each loader, side and place with the text one
  expects, and checks links, counts and hashes. It failed in its first round before the repair.
- Lesson: [LESSONS.md](../LESSONS.md), "three loaders, four positions"
