# Bug: an update of a removed array or object changed something else

- Fix / issue: the commit that adds this file.
- Symptom: `(delete json $d.o, delete json $d.o.l[0])` deleted the first element of `$d.l`, an array the query does not
  name. `(delete json $d.l[0], delete json $d.l[0].p)` removed the member of `$d.l[1]`. Other pairs ended with a
  `NullPointerException`. No error was reported in the first two cases, and the change was committed.
- Trigger: a query that removes or replaces an object or array and also updates what is in it.
- Root cause: every update placed the writer with `moveTo(nodeKey)` and did not look at the answer. The node was gone,
  so the writer stayed where the removal had left it, on a neighbour of the removed node, and the update went there.
- Why tests missed it: queries with several updates had targets beside each other, never one in the other.
- Regression test: `JsonUpdatesTest.updatesOfWhatTheQueryRemoves` (6 of 9 cases failed before).
- Lesson: a cursor move that can fail is followed by a decision ([lesson](../lessons.d/update-of-a-removed-item.md)).
