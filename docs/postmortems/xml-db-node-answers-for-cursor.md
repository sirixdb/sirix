# Bug: `XmlDBNode.getDeweyID()` answered for the cursor, not for the node

- Fix / issue: found while reviewing [#1680](https://github.com/sirixdb/sirix/pull/1680).
- Symptom: `XmlDBNode.getDeweyID()` and `getPCR()` returned the DeweyID and the path class of whichever
  node another `XmlDBNode` of the same reader had read last.
- Trigger: two nodes of one query result; read the second, then ask the first.
- Root cause: All nodes of one reader share its cursor, and every getter moves it to its own node first.
  These two did not.
- Fix: both move the cursor first. Comparison in document order was right: it uses the DeweyID a node
  keeps from its creation.
- Why tests missed it: The only test that called `getDeweyID()` called it with the cursor in place.
- Regression test: `XmlDBNodeComparisonTest.deweyIdAndPathClassAreTheOnesOfTheNodeRegardlessOfTheCursor`.
  Before the fix: `expected: <1.17> but was: <1>`.
- Lesson: see [LESSONS.md](../LESSONS.md).
