# Bug: an update of a large object took time with the square of its members

- Fix / issue: the commit that adds this file.
- Symptom: `insert json {"new":1} into` an object of 1,000, 4,000 and 8,000 members took 191, 672 and 2,071 ms; with the
  engine before the repaired rules of updates 164, 292 and 360 ms.
- Trigger: every insertion, replacement, renaming or deletion of a member. The engine compares the keys that the object
  has after all updates of a query (JNUP0006) and reads them with `name(0)`, `name(1)`, ...
- Root cause: `JsonDBObject.name` and `value` moved to the first member and walked to the position at every call, and
  `name` made an item of each member on the way.
- Why tests missed it: no budget covered members by position, and the objects of the tests are small. A count of
  instructions for an object that grows with each insertion showed it.
- Repair: the object remembers where the last position was. Objects that are never asked by position need no more
  memory: the reference took the place of a field that had the same value in every object.
- Regression test: `ObjectMemberPositionWorkBudgetTest` (126,250 moves for 500 members before, at most 2,000 now).
- Lesson: access by position to a list needs a place to go on from ([lesson](../lessons.d/object-members-by-position.md)).
