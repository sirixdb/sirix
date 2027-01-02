# Bug: a JSON value moved to or from the document root was wrong in the CAS index

- Fix / issue: the pull request that adds this file; requirement
  [JAPI-313](../../spec/JAPI-java-api.md#japi-313--a-move-keeps-the-indexes-in-step).
- Symptom: with a CAS index, an array element that was moved to the root of the document was no longer
  found by its value. A root value that was moved into an array was found, but its old entry stayed, and
  the index named a node that no longer existed once the array was removed.
- Trigger: `moveSubtreeToFirstChild`, `moveSubtreeToLeftSibling` or `moveSubtreeToRightSibling` of a string,
  number or boolean that is, or becomes, a direct child of the document root. An import did not
  reach it before: it removed such a value and inserted a new one. Since an import keeps the identity of
  unchanged nodes (JAPI-309) it moves the value, for example from `1` to `[1,1e2]`.
- Root cause: insertion, removal and update file a value below the document root under path 0.
  `notifySubtreeIndexChange`, which only moves and renames use, left such a value out, so the move wrote
  neither the deletion at the old place nor the insertion at the new one.
- Fix: the move takes the path from the same method as the removal.
- Neighbours checked: the path statistics hold nothing for path 0, so their exception for the document root is
  right. XML has no text directly below the document root. NAME and PATH entries belong to
  fields and arrays, which carry their own path.
- Existing stores: an index in which such a move left a wrong entry keeps it until the index is created again.
- Why tests missed it: tests of moves used elements of arrays and members of objects, never a value as the
  whole document. The comparison of an index with a scan joined all entries into one set, so an entry
  that a node had twice was not seen until the node was gone. A property test of the imports found it in
  one of its runs.
- Regression test: `JsonMoveIndexTest`; `ImportIndexPropertyTest` compares the indexes after random JSON imports
  with new builds, entry by entry; the comparison (`JsonIdentityIndexOracle`) refuses a second CAS entry
  for one node now, and `JsonNewVersionOraclePropertyTest` replays the imports that failed.

  ```sh
  ./gradlew :sirix-core:test --tests '*JsonMoveIndexTest' --tests '*ImportIndexPropertyTest' --tests '*JsonNewVersionOraclePropertyTest'
  ```

- Lesson: a change that makes a caller use another operation puts that operation's defects into the
  caller. The permanent destination is [LESSONS.md](../LESSONS.md), added through
  [the lesson fragment](../lessons.d/json-root-value-move-index.md).
