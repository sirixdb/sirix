# Bug: an insert into an index with a leaf limit failed with "structural path is malformed"

- Fix / issue: the commit that adds this file. The fault came with the leaf limit of the temporal aggregates and is in
  pull request 1740 (`4284b979b`) as well. It was never on main.
- Symptom: `IllegalStateException: HOT published structural path is malformed at page N` from a put into the tree of the
  temporal aggregates. The transaction can only be rolled back, so the load or the commit is lost. Nothing wrong is stored.
- Trigger: 14 keys with values of 2,040 bytes and a limit of 4,128 bytes, `22b2 517c 53e6 533e 2575 25c4 2325 23df 238a 2095
  25fe 25b0 24da 206f`; 22 keys with the limit of 8,256. In random streams of up to 4,000 keys one in 40 and one in
  about 130 failed.
- Root cause: a leaf can hold keys on both sides of a bit in front of its node's first one. Such a leaf must not be split
  below that node (I11), so the writer asks first whether the leaf takes the key in place (`leafTakesKeyInPlace`). That
  question counted the room up to the end of the page. An index with a limit splits the leaf earlier. The answer was
  "in place", and the insert then published a node with a child whose first bit lies in front of its own.
- Why tests missed it: the property test of the trie over all index kinds had no limit. The tests of the limit looked at
  sizes and at streams in the order of an aggregate. The sweep that shows the fault carries `@Tag("stress")`, and was not
  run for the pull request that brought the limit.
- Regression test: `HOTStraddlingLastChildTest.aLeafThatIsFullByItsLimitDoesNotTakeAKeyInPlace` with both streams; each
  fails without the fix. `HOTLargeValuePropertyTest` now gives half of its indexes a limit between 1 and 65,536
  bytes. 1,600 random streams with limits of 4,128 to 8,256 bytes pass.
- Lesson: a new limit has to reach every place that asks for room, see [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
