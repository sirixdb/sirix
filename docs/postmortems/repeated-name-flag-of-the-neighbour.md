# Bug: a removed member gives the flag of a repeated name to the object before it

- Fix / issue: case 14 of the [loss search](../../LOSS-SEARCH.md); TXN-915 clause 5.
- Symptom: a path class has the flag of a repeated member name, and no object has the name twice. No answer is wrong:
  the flag makes queries over the field take the way that looks at every member, which reads more. It stays until the
  last member of the class is gone.
- Trigger: in one transaction a stored object gets a member and loses it again, by a move or a removal, and then the object
  whose node key is one lower gets a member of the same name. Empty objects that follow each other have such keys.
- Root cause: the transaction keeps the highest object with the name for each path class. When that object loses the
  member, the key minus one took its place, to say "none from here on". But that number is also the key of the object
  before it, and was read as "this object has the name".
- Repair: each object has two numbers now, one for "has the name" and the one below it for "had it". The second one is
  the number of no object.
- Since when: since the flag exists; main has none.
- Why tests missed it: `RepeatedNameFlagPropertyTest` can find it and did, with a seed of its own after many runs. The
  tests with fixed steps looked at the object that lost the member and not at the ones beside it.
- Cost: one shift for each member that comes or goes, no memory, no reading.
- Regression test: `RepeatedNameFlagTest.aMemberThatLeftDoesNotCountForTheObjectsBeside` (4 positions, 1 fails before).
- Lesson: a special value taken from the range of the ordinary ones needs a proof that no ordinary one has it
  ([lesson](../LESSONS.md), fragment `repeated-name-flag-of-the-neighbour`).
