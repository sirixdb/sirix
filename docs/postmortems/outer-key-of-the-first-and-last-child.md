# Bug: the check of an insert did not judge the last key of a last child

- Fix / issue: the commit that adds this file. The fault came with the check of an insert that reads no child the
  insert did not change (pull request 1740, `1853261e43`). It was never on main.
- Symptom: none was seen. An insert that gave the last child of a node a partial key which fits the first key below
  that child and not the last one was taken, and the node then led the other keys below the child to another child:
  a reader would not have found them. The same held for the first key of a first child.
- Trigger: a handler that writes such a partial key. No handler is known to, and no test showed one; the exhaustive
  check of FMT-311 clause 5 would have refused it.
- Root cause: FMT-311 clause 1.4 requires that a child which the partial keys do not prove is read and that the node
  leads its own first and last key to it. The writer judged the two edges of the child, each of which holds the
  last key of one child and the first key of the next. The last child has no edge behind it and the first none in
  front, so the last key of the one and the first key of the other were in no edge, and the code had no other place
  that read them.
- Why tests missed it: the tests of the check spoiled a partial key of a child in the middle of a node, or of a leaf
  with one key. The mutation analysis of these lines had not run: the part of the pull request which held them ran
  out of its time, and I had not run the lines through it on my machine before the push. The defect showed when the
  tests for the surviving mutants were written from the clause, case by case.
- Regression test: `HOTKeptChildComparisonTest` (`aLastLeafWhoseLastKeyTheNodeMisleadsIsRefused`,
  `aLastNodeWhoseLastKeyTheNodeMisleadsIsRefused`, `aFirstLeafWhoseFirstKeyTheNodeMisleadsIsRefused`). Each fails on
  the code as it was with "the insert has to be refused"; the cases beside them, in which the node leads the key
  right, pass before and after.
- Lesson: a check made of pairs misses the ends, see [LESSONS.md](../LESSONS.md)
  (see the [fragment convention](../../changelog.d/README.md)).
